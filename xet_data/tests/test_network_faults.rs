//! End-to-end client behavior under network faults injected by the simulation proxy in front of the local CAS
//! server: resets and truncation mid-response, stalls, resets on pooled connections, and resets mid-upload.

use std::sync::Arc;
use std::time::{Duration, Instant};

use xet_client::cas_client::simulation::{ClientTestingUtils, FaultAction, FaultInjector, FaultRule};
use xet_client::cas_client::{LocalTestServer, LocalTestServerBuilder};
use xet_data::DataError;
use xet_data::file_reconstruction::FileReconstructionError;
use xet_data::processing::configurations::TranslatorConfig;
use xet_data::processing::{FileDownloadSession, FileUploadSession, Sha256Policy, XetFileInfo};
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;

const FILE_SIZE: usize = 4 * 1024 * 1024;
const FETCH_TERM: &str = "GET /v1/fetch_term";
const FAULT_AT_BYTES: u64 = 16 * 1024;
const POST_SHARD_V2: &str = "POST /v2/shards";
const POST_SHARD_V1: &str = "POST /v1/shards";
/// Response offsets, measured against the local server (the `date` header is fixed-width, so they are stable).
///
/// `POST /v2/shards` answers with a ~229 byte head and five NDJSON frames of 45, 45, 42, 40, and 18 bytes (the last is
/// the terminal `result` frame), ~419 bytes in all. 300 lands inside the second frame.
const SHARD_V2_CUT_BYTES: u64 = 300;
/// `GET /v2/reconstructions/` answers with a ~225 byte head and a ~475 byte JSON body, ~700 bytes in all.
const RECONSTRUCTION_CUT_BYTES: u64 = 400;
/// Larger than any single range of the multirange test file, smaller than all three ranges in one multipart body.
const MULTIRANGE_CUT_BYTES: u64 = 24 * 1024;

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
        let temp = tempfile::TempDir::new().unwrap();
        let server = LocalTestServerBuilder::new().with_fault_injection().start().await;
        let translator = Self::translator(&server, &temp, configure);
        Self {
            server,
            translator,
            temp,
        }
    }

    fn translator(
        server: &LocalTestServer,
        temp: &tempfile::TempDir,
        configure: impl FnOnce(&mut XetConfig),
    ) -> Arc<TranslatorConfig> {
        let mut config = XetConfig::default();
        config.client.retry_base_delay = Duration::from_millis(10);
        configure(&mut config);
        let ctx = XetContext::with_config(config).unwrap();
        Arc::new(TranslatorConfig::test_server_config(&ctx, server.http_endpoint(), temp.path()).unwrap())
    }

    fn faults(&self) -> &FaultInjector {
        self.server.fault_injector().unwrap()
    }

    async fn upload(&self, files: &[&[u8]]) -> Vec<XetFileInfo> {
        self.upload_timing_finalize(files).await.0
    }

    /// Uploads `files` and also returns how long `finalize` took.
    async fn upload_timing_finalize(&self, files: &[&[u8]]) -> (Vec<XetFileInfo>, Duration) {
        let session = FileUploadSession::new(self.translator.clone()).await.unwrap();
        let mut xfis = Vec::new();
        for (i, data) in files.iter().enumerate() {
            let (_id, mut cleaner) = session
                .start_clean(Some(format!("file_{i}").into()), Some(data.len() as u64), Sha256Policy::Compute)
                .unwrap();
            cleaner.add_data(data).await.unwrap();
            xfis.push(cleaner.finish().await.unwrap().0);
        }
        let start = Instant::now();
        session.finalize().await.unwrap();
        (xfis, start.elapsed())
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

    /// A download session on the same server whose config differs from the one used for uploads.
    async fn download_session_with(&self, configure: impl FnOnce(&mut XetConfig)) -> Arc<FileDownloadSession> {
        let translator = Self::translator(&self.server, &self.temp, configure);
        FileDownloadSession::new(translator, None).await.unwrap()
    }
}

async fn assert_download_recovers(env: &FaultTestEnv, action: FaultAction, session: Arc<FileDownloadSession>) {
    let data = test_data(1, FILE_SIZE);
    let xfis = env.upload(&[&data]).await;
    let rule = env.faults().add_rule(FaultRule::new(FETCH_TERM, action));

    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
    assert_eq!(env.faults().fired_count(rule), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_mid_body_reset() {
    let env = FaultTestEnv::new(|_| {}).await;
    let session = env.download_session().await;
    assert_download_recovers(&env, FaultAction::ResetAfterResponseBytes(FAULT_AT_BYTES), session).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_truncated_body() {
    let env = FaultTestEnv::new(|_| {}).await;
    let session = env.download_session().await;
    assert_download_recovers(&env, FaultAction::CloseAfterResponseBytes(FAULT_AT_BYTES), session).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_stalled_body() {
    let env = FaultTestEnv::new(|_| {}).await;
    let session = env
        .download_session_with(|c| c.client.read_timeout = Duration::from_secs(1))
        .await;
    assert_download_recovers(&env, FaultAction::StallAfterResponseBytes(FAULT_AT_BYTES), session).await;
}

/// The rule matches only requests that are not the first on their connection, so `fired_count == 1` shows the reset
/// hit a connection pooled by the first download.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_retries_after_reset_on_pooled_connection() {
    let env = FaultTestEnv::new(|_| {}).await;
    let first = test_data(1, FILE_SIZE);
    let second = test_data(2, FILE_SIZE);
    let xfis = env.upload(&[&first, &second]).await;

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "first").await.unwrap(), first);

    let rule = env
        .faults()
        .add_rule(FaultRule::new(FETCH_TERM, FaultAction::ResetOnRequest).with_reused_connection_only());
    assert_eq!(env.download(&session, &xfis[1], "second").await.unwrap(), second);
    assert_eq!(env.faults().fired_count(rule), 1);
}

async fn assert_upload_recovers(env: &FaultTestEnv, request_line: &str, action: FaultAction) {
    let data = test_data(3, FILE_SIZE);
    let rule = env.faults().add_rule(FaultRule::new(request_line, action));
    let xfis = env.upload(&[&data]).await;
    assert_eq!(env.faults().fired_count(rule), 1);

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_grant_xorb_upload_recovers_after_mid_body_reset() {
    let env = FaultTestEnv::new(|_| {}).await;
    assert_upload_recovers(&env, "PUT /simulation/xorb-uploads/", FaultAction::ResetAfterRequestBytes(64 * 1024)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_direct_xorb_upload_retries_after_mid_body_reset() {
    let env = FaultTestEnv::new(|c| c.client.legacy_direct_xorb_upload = true).await;
    assert_upload_recovers(&env, "POST /v1/xorbs/", FaultAction::ResetAfterRequestBytes(64 * 1024)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_fails_when_faults_outlast_retries() {
    const RETRY_MAX_ATTEMPTS: usize = 2;
    let env = FaultTestEnv::new(|c| c.client.retry_max_attempts = RETRY_MAX_ATTEMPTS).await;
    let data = test_data(1, FILE_SIZE);
    let xfis = env.upload(&[&data]).await;
    let rule = env.faults().add_rule(
        FaultRule::new(FETCH_TERM, FaultAction::ResetAfterResponseBytes(FAULT_AT_BYTES)).with_times(usize::MAX),
    );

    let session = env.download_session().await;
    let result = tokio::time::timeout(Duration::from_secs(60), env.download(&session, &xfis[0], "out"))
        .await
        .expect("download hung instead of failing");
    let err = result.unwrap_err();
    // The inner `ClientError` variant is not stable (the body failure surfaces as a wrapped I/O error), so only the
    // reconstruction-over-client layering is asserted.
    assert!(
        matches!(err, DataError::FileReconstructionError(FileReconstructionError::ClientError(_))),
        "unexpected error: {err:?}"
    );
    // The initial attempt plus `RETRY_MAX_ATTEMPTS` retries.
    assert_eq!(env.faults().fired_count(rule), RETRY_MAX_ATTEMPTS + 1);
}

/// The server completes the request, then the client sees an RST instead of the response, so the retry repeats work
/// the server already did.
const LOST_RESPONSE: FaultAction = FaultAction::ResetAfterResponseBytes(0);

/// A network fault is not a 404/501, so the client must retry `/v2/shards` rather than fall back to v1. The rule on
/// `/v1/shards` would fire on any fallback attempt.
async fn assert_shard_upload_recovers_without_v1_fallback(action: FaultAction) {
    let env = FaultTestEnv::new(|_| {}).await;
    let v1_rule = env
        .faults()
        .add_rule(FaultRule::new(POST_SHARD_V1, FaultAction::ResetOnRequest).with_times(usize::MAX));
    assert_upload_recovers(&env, POST_SHARD_V2, action).await;
    assert_eq!(env.faults().fired_count(v1_rule), 0, "client fell back to the v1 shard API");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shard_upload_recovers_after_lost_response() {
    assert_shard_upload_recovers_without_v1_fallback(LOST_RESPONSE).await;
}

/// The cut lands after the response head and the first progress frame but before the terminal `result` frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shard_upload_recovers_after_truncated_ndjson_stream() {
    assert_shard_upload_recovers_without_v1_fallback(FaultAction::CloseAfterResponseBytes(SHARD_V2_CUT_BYTES)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_direct_xorb_upload_recovers_after_lost_response() {
    let env = FaultTestEnv::new(|c| c.client.legacy_direct_xorb_upload = true).await;
    assert_upload_recovers(&env, "POST /v1/xorbs/", LOST_RESPONSE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_xorb_commit_recovers_after_lost_response() {
    let env = FaultTestEnv::new(|_| {}).await;
    assert_upload_recovers(&env, "POST /v1/xorb-commits/", LOST_RESPONSE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_xorb_grant_request_recovers_after_lost_response() {
    let env = FaultTestEnv::new(|_| {}).await;
    assert_upload_recovers(&env, "POST /v1/xorb-grants/", LOST_RESPONSE).await;
}

/// Faults the default (v2) reconstruction response after the head but inside the JSON body.
async fn assert_reconstruction_metadata_fault_recovers(action: FaultAction) {
    let env = FaultTestEnv::new(|_| {}).await;
    let data = test_data(1, FILE_SIZE);
    let xfis = env.upload(&[&data]).await;
    let rule = env.faults().add_rule(FaultRule::new("GET /v2/reconstructions/", action));

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
    assert_eq!(env.faults().fired_count(rule), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_recovers_after_truncated_reconstruction_metadata() {
    assert_reconstruction_metadata_fault_recovers(FaultAction::CloseAfterResponseBytes(RECONSTRUCTION_CUT_BYTES)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_download_recovers_after_reset_in_reconstruction_metadata() {
    assert_reconstruction_metadata_fault_recovers(FaultAction::ResetAfterResponseBytes(RECONSTRUCTION_CUT_BYTES)).await;
}

/// Three disjoint chunk ranges of one xorb with multirange fetching enabled make the client send a single fetch with
/// three ranges, which the server answers with `multipart/byteranges`; the client buffers that body with
/// `resp.bytes()`.
///
/// Nothing exposes the response content type, so the fault offset proves it instead: a single-range response is one
/// range of the file (about a third of the multipart body) and is shorter than `MULTIRANGE_CUT_BYTES`, so a
/// byte-limit fault fires only on the multi-range response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multirange_download_recovers_after_mid_body_reset() {
    const CHUNK_SIZE: usize = 8 * 1024;
    let env = FaultTestEnv::new(|c| c.client.enable_multirange_fetching = true).await;
    let file = env
        .server
        .remote_client()
        .upload_random_file(&[(1, (0, 2)), (1, (4, 6)), (1, (8, 10))], CHUNK_SIZE)
        .await
        .unwrap();
    let xfi = XetFileInfo::new(file.file_hash.hex(), file.data.len() as u64);
    let rule = env
        .faults()
        .add_rule(FaultRule::new(FETCH_TERM, FaultAction::ResetAfterResponseBytes(MULTIRANGE_CUT_BYTES)));

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfi, "out").await.unwrap(), file.data.as_ref());
    assert_eq!(env.faults().fired_count(rule), 1);
}

/// Telemetry failures must neither fail transfers nor delay `finalize` beyond `final_flush_timeout`. Telemetry is not
/// retried, so each fault hits at most a handful of requests.
async fn assert_telemetry_is_best_effort(action: FaultAction) {
    const FINAL_FLUSH_TIMEOUT: Duration = Duration::from_millis(200);
    let env = FaultTestEnv::new(|c| {
        c.telemetry.enabled = true;
        c.telemetry.final_flush_timeout = FINAL_FLUSH_TIMEOUT;
        c.telemetry.request_timeout = Duration::from_secs(1);
    })
    .await;
    let rule = env
        .faults()
        .add_rule(FaultRule::new("POST /v1/telemetry", action).with_times(usize::MAX));

    let data = test_data(5, FILE_SIZE);
    let (xfis, finalize_time) = env.upload_timing_finalize(&[&data]).await;
    assert!(
        finalize_time < FINAL_FLUSH_TIMEOUT + Duration::from_secs(1),
        "finalize took {finalize_time:?} with a final flush timeout of {FINAL_FLUSH_TIMEOUT:?}"
    );

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
    assert!(env.faults().fired_count(rule) >= 1, "no telemetry request was faulted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_transfers_succeed_when_telemetry_stalls() {
    assert_telemetry_is_best_effort(FaultAction::StallAfterResponseBytes(0)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_transfers_succeed_when_telemetry_is_reset() {
    assert_telemetry_is_best_effort(FaultAction::ResetOnRequest).await;
}

/// A failed global dedup lookup means no dedup, not a failed upload. The first chunk of every file is always eligible
/// for a lookup (`global_chunk_index == 0` in `FileDeduplicator`), so uploading any file makes one, and
/// `fired_count >= 1` shows it was made and faulted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_upload_succeeds_when_global_dedup_lookup_fails() {
    let env = FaultTestEnv::new(|c| c.client.retry_max_attempts = 1).await;
    let rule = env
        .faults()
        .add_rule(FaultRule::new("GET /v1/chunks/", FaultAction::ResetOnRequest).with_times(usize::MAX));

    let data = test_data(6, FILE_SIZE);
    let xfis = env.upload(&[&data]).await;
    assert!(env.faults().fired_count(rule) >= 1, "no global dedup lookup was faulted");

    let session = env.download_session().await;
    assert_eq!(env.download(&session, &xfis[0], "out").await.unwrap(), data);
}
