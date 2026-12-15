//! End-to-end coverage for client transfer telemetry, against the simulation CAS server.
//!
//! These tests matter more than they look. `Client::transfer_telemetry` has a *default* body
//! returning `None`, so a `RemoteClient` override with a mistyped signature would compile cleanly
//! and silently never be called - no unit test in `xet_client` or `xet_data` would notice. Only
//! driving a real transfer through a real HTTP server catches that.
//!
//! They also pin the wire shape. What a consumer receives is the serialized document, not the Rust
//! struct, so the key set is asserted here as well as in the payload unit tests.
//!
//! Every test here is `#[serial(env)]`: several set process-global environment variables, and
//! `serial` serializes a test against other *serial* tests, not against the parallel ones it would
//! otherwise poison.

#![cfg(feature = "simulation")]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use xet_client::cas_client::LocalTestServerBuilder;
use xet_core_structures::merklehash::compute_data_hash;
use xet_data::deduplication::Chunker;
use xet_data::file_reconstruction::ResumeMetadataWriter;
use xet_data::processing::configurations::TranslatorConfig;
use xet_data::processing::test_utils::TestEnvironment;
use xet_data::processing::{FileDownloadOptions, FileDownloadSession, FileUploadSession, Sha256Policy, XetFileInfo};
use xet_data::telemetry::TELEMETRY_SCHEMA_VERSION;
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;
use xet_runtime::utils::EnvVarGuard;

/// The exact key set an upload document must carry. Mirrors `UPLOAD_KEYS` in
/// `xet_data/src/telemetry/payload.rs`, asserted here against what actually crossed the wire.
const UPLOAD_KEYS: &[&str] = &[
    "arch",
    "client_version",
    "compression_ratio",
    "concurrency_limit",
    "cpu_count",
    "dedup_bytes",
    "dedup_chunks",
    "dedup_ratio",
    "defrag_prevented_dedup_bytes",
    "defrag_prevented_dedup_chunks",
    "direct_xorb_upload_bytes",
    "direct_xorb_upload_count",
    "direct_xorb_upload_ms",
    "direction",
    "duration_ms",
    "endpoint_host",
    "error_class",
    "ewma_throughput_bps",
    "finalize_ms",
    "global_dedup_bytes",
    "global_dedup_chunks",
    "grant_fallback_count",
    "grant_unreachable_count",
    "grant_xorb_upload_bytes",
    "grant_xorb_upload_count",
    "grant_xorb_upload_ms",
    "ingest_ms",
    "logical_throughput_bps",
    "mean_concurrency",
    "memory_limit_bytes",
    "n_files",
    "new_bytes",
    "new_chunks",
    "os",
    "outcome",
    "peak_concurrency",
    "schema_version",
    "seq",
    "shard_bytes_uploaded",
    "shard_cache_bytes",
    "shard_cache_limit_bytes",
    "shard_validation_entries",
    "shards_completed",
    "shards_total",
    "system_memory_bytes",
    "terminal",
    "throughput_bps",
    "total_bytes",
    "total_bytes_completed",
    "total_chunks",
    "transfer_bytes",
    "transfer_bytes_completed",
    "transfer_id",
    "xorb_bytes_uploaded",
];

async fn upload_bytes(session: &Arc<FileUploadSession>, name: &str, data: &[u8]) -> XetFileInfo {
    let (_id, mut cleaner) = session
        .start_clean(Some(name.into()), Some(data.len() as u64), Sha256Policy::Compute)
        .unwrap();
    cleaner.add_data(data).await.unwrap();
    cleaner.finish().await.unwrap().0
}

/// Waits for at least `n` documents to arrive.
///
/// Terminal documents on the finalize path are awaited by the client, but the `Drop` path and
/// heartbeats are detached, so their arrival is inherently racy.
async fn wait_for_docs(fetch: impl Fn() -> Vec<Value>, n: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let docs = fetch();
        if docs.len() >= n {
            return docs;
        }
        if Instant::now() > deadline {
            panic!("timed out waiting for {n} telemetry document(s); got {}", docs.len());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn sorted_keys(metrics: &Value) -> Vec<String> {
    let mut keys: Vec<_> = metrics
        .as_object()
        .expect("metrics must be an object")
        .keys()
        .cloned()
        .collect();
    keys.sort();
    keys
}

/// Asserts the five-key envelope the server validates.
fn assert_envelope(doc: &Value, expected_event: &str) {
    let mut keys: Vec<_> = doc.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, vec!["event", "metrics", "session_id", "time", "user_agent"]);

    assert_eq!(doc["event"], expected_event);
    assert!(doc["session_id"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(doc["user_agent"].as_str().is_some_and(|s| !s.is_empty()));
    doc["time"]
        .as_str()
        .unwrap()
        .parse::<jiff::Timestamp>()
        .expect("time must be RFC3339");

    // The camelCase spelling is only a server-side alias for older clients, and a body carrying
    // both is rejected as a duplicate field.
    assert!(doc.get("userAgent").is_none(), "must not send the camelCase spelling too");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_upload_emits_one_terminal_document() {
    let env = TestEnvironment::new().await;

    let session = FileUploadSession::new(env.config.clone()).await.unwrap();
    upload_bytes(&session, "a.bin", &vec![0xAB; 64 * 1024]).await;
    upload_bytes(&session, "b.bin", &vec![0xCD; 32 * 1024]).await;
    session.finalize().await.unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 1, "expected exactly one terminal document, got {docs:#?}");

    let doc = &docs[0];
    assert_envelope(doc, "xet_upload_summary");

    let metrics = &doc["metrics"];
    assert_eq!(sorted_keys(metrics), UPLOAD_KEYS, "the wire key set drifted from the payload definition");
    assert_eq!(metrics["direction"], "upload");
    assert_eq!(metrics["outcome"], "ok");
    assert_eq!(metrics["error_class"], "none");
    assert_eq!(metrics["terminal"], true);
    assert_eq!(metrics["seq"], 0);
    assert_eq!(metrics["n_files"], 2);
    assert_eq!(metrics["total_bytes"], 96 * 1024);
    assert!(metrics["new_bytes"].as_u64().unwrap() > 0);
    assert!(metrics["xorb_bytes_uploaded"].as_u64().unwrap() > 0);
    assert!(metrics["grant_xorb_upload_count"].as_u64().unwrap() > 0);
    assert_eq!(metrics["grant_xorb_upload_bytes"], metrics["xorb_bytes_uploaded"]);
    assert_eq!(metrics["direct_xorb_upload_count"], 0);
    assert_eq!(metrics["direct_xorb_upload_bytes"], 0);
    assert_eq!(metrics["direct_xorb_upload_ms"], 0);
    assert_eq!(metrics["grant_fallback_count"], 0);
    assert_eq!(metrics["grant_unreachable_count"], 0);
    assert!(metrics["endpoint_host"].as_str().unwrap().starts_with("127.0.0.1"));
    assert!(metrics["concurrency_limit"].as_u64().unwrap() >= 1);
    assert!(metrics["mean_concurrency"].as_f64().unwrap() > 0.0, "the upload's requests held slots");
}

/// The shard cache size is measured when a session starts, so a second upload sees the shard the first one exported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_upload_reports_shard_cache_and_memory() {
    let env = TestEnvironment::new().await;

    let first = FileUploadSession::new(env.config.clone()).await.unwrap();
    upload_bytes(&first, "a.bin", &vec![0xAB; 64 * 1024]).await;
    first.finalize().await.unwrap();

    let second = FileUploadSession::new(env.config.clone()).await.unwrap();
    upload_bytes(&second, "b.bin", &vec![0xCD; 32 * 1024]).await;
    second.finalize().await.unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 2, "expected one terminal document per session, got {docs:#?}");
    let (first, second) = (&docs[0]["metrics"], &docs[1]["metrics"]);

    assert_eq!(first["shard_cache_bytes"], 0, "the cache starts empty");
    assert!(second["shard_cache_bytes"].as_u64().unwrap() > 0, "the first upload's shard is now cached");
    let limit = env.config.ctx.config.shard.cache_size_limit.as_u64();
    assert_eq!(first["shard_cache_limit_bytes"], limit);
    assert_eq!(second["shard_cache_limit_bytes"], limit);

    for metrics in [first, second] {
        assert!(metrics["system_memory_bytes"].as_u64().unwrap() > 0);
        assert!(metrics["memory_limit_bytes"].is_u64());
        assert_eq!(metrics["schema_version"], TELEMETRY_SCHEMA_VERSION);
    }
}

/// With the grant API off, every xorb falls back to `POST /v1/xorbs` and is counted there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_upload_counts_xorbs_uploaded_through_direct_fallback() {
    let env = TestEnvironment::new().await;
    env.set_xorb_upload_grants_enabled(false).await;

    let session = FileUploadSession::new(env.config.clone()).await.unwrap();
    upload_bytes(&session, "a.bin", &vec![0xAB; 64 * 1024]).await;
    session.finalize().await.unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 1, "expected exactly one terminal document, got {docs:#?}");
    let metrics = &docs[0]["metrics"];
    assert_eq!(metrics["grant_xorb_upload_count"], 0);
    assert_eq!(metrics["grant_xorb_upload_bytes"], 0);
    assert_eq!(metrics["grant_xorb_upload_ms"], 0);
    assert!(metrics["direct_xorb_upload_count"].as_u64().unwrap() > 0);
    assert!(metrics["direct_xorb_upload_bytes"].as_u64().unwrap() > 0);
    assert_eq!(metrics["grant_fallback_count"], 0, "grants were not offered, so no grant was issued");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_download_emits_one_terminal_document() {
    let env = TestEnvironment::new().await;

    let data = vec![0x5A; 128 * 1024];
    let upload = FileUploadSession::new(env.config.clone()).await.unwrap();
    let xfi = upload_bytes(&upload, "f.bin", &data).await;
    upload.finalize().await.unwrap();

    let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
    let out = env.base_dir.join("out.bin");
    download
        .download_file(&xfi, &out, FileDownloadOptions::default())
        .await
        .unwrap();
    download.finalize().await.unwrap();

    assert_eq!(std::fs::read(&out).unwrap(), data);

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 2, "expected one upload and one download document, got {docs:#?}");

    let doc = docs
        .iter()
        .find(|d| d["event"] == "xet_download_summary")
        .expect("no download document");
    assert_envelope(doc, "xet_download_summary");

    let metrics = &doc["metrics"];
    assert_eq!(metrics["direction"], "download");
    assert_eq!(metrics["outcome"], "ok");
    assert_eq!(metrics["terminal"], true);
    assert_eq!(metrics["n_files"], 1);
    assert!(metrics.get("expansion_ratio").is_some(), "download-only key missing");
    assert_eq!(metrics["resumed_file_count"], 0);
    assert_eq!(metrics["resume_fallback_count"], 0);
    assert!(metrics["concurrency_limit"].as_u64().unwrap() >= 1);
    assert!(metrics["mean_concurrency"].as_f64().unwrap() > 0.0, "the download's requests held slots");
    // Upload-only keys must not appear on a download document.
    assert!(metrics.get("dedup_ratio").is_none());
    assert!(metrics.get("ingest_ms").is_none());
}

/// Reproduces what an interrupted download leaves behind: the first `n_chunks` chunks of `data` at
/// `path` (with `corrupt` flipping a byte), and resume metadata recording their lengths at the path
/// `FileDownloadSession` looks for it. Returns the prefix length.
fn seed_interrupted_download(
    config: &TranslatorConfig,
    xfi: &XetFileInfo,
    path: &Path,
    data: &[u8],
    n_chunks: usize,
    corrupt: bool,
) -> usize {
    let chunks = Chunker::default().next_block(data, true);
    assert!(chunks.len() > n_chunks, "test data must span more than {n_chunks} chunks");
    let chunk_lengths: Vec<u32> = chunks[..n_chunks].iter().map(|c| c.data.len() as u32).collect();
    let prefix_len: usize = chunk_lengths.iter().map(|&l| l as usize).sum();

    let mut prefix = data[..prefix_len].to_vec();
    if corrupt {
        prefix[0] ^= 0xFF;
    }
    std::fs::write(path, prefix).unwrap();

    // Mirrors `FileDownloadSession::resume_metadata_path`.
    let destination = std::path::absolute(path).unwrap();
    let destination_key = compute_data_hash(destination.as_os_str().as_encoded_bytes());
    let metadata_path = config
        .shard_cache_directory
        .parent()
        .unwrap()
        .join("resume_metadata")
        .join(format!("{}-{}", xfi.hash(), destination_key.hex()));
    std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
    let mut metadata = ResumeMetadataWriter::open(&metadata_path, xfi.merkle_hash().unwrap()).unwrap();
    metadata.write_chunk_lengths(&chunk_lengths).unwrap();

    prefix_len
}

/// Resumed downloads, and those re-downloaded after failing verification, are counted per transfer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_download_reports_resumed_and_fallback_files() {
    let env = TestEnvironment::new().await;

    // Pseudo-random so the chunker finds several boundaries.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let data: Vec<u8> = (0..512 * 1024)
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) as u8
        })
        .collect();
    let upload = FileUploadSession::new(env.config.clone()).await.unwrap();
    let xfi = upload_bytes(&upload, "f.bin", &data).await;
    upload.finalize().await.unwrap();

    let fresh = env.base_dir.join("fresh.bin");
    let no_metadata = env.base_dir.join("no_metadata.bin");
    std::fs::write(&no_metadata, &data[..1000]).unwrap();
    let resumed = env.base_dir.join("resumed.bin");
    let prefix_len = seed_interrupted_download(&env.config, &xfi, &resumed, &data, 2, false);
    let corrupt = env.base_dir.join("corrupt.bin");
    seed_interrupted_download(&env.config, &xfi, &corrupt, &data, 2, true);

    let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
    for path in [&fresh, &no_metadata, &resumed, &corrupt] {
        download
            .download_file(&xfi, path, FileDownloadOptions::default().resume(true))
            .await
            .unwrap();
        assert_eq!(std::fs::read(path).unwrap(), data);
    }
    download.finalize().await.unwrap();

    let docs = env.telemetry_docs();
    let doc = docs
        .iter()
        .find(|d| d["event"] == "xet_download_summary")
        .expect("no download document");
    let metrics = &doc["metrics"];
    assert_eq!(metrics["outcome"], "ok");
    assert_eq!(metrics["n_files"], 4);
    // `fresh.bin` did not exist and `no_metadata.bin` had no metadata, so both downloaded in full
    // even though `resume` was set.
    assert_eq!(metrics["resumed_file_count"], 2);
    assert_eq!(metrics["resume_fallback_count"], 1);
    // The fallback's abandoned attempt is withdrawn, so each file counts once.
    assert_eq!(metrics["total_bytes"], (4 * data.len() - prefix_len) as u64);
}

/// Upload and download in the same session share a `session_id` but must be distinguishable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_transfer_id_separates_directions() {
    let env = TestEnvironment::new().await;

    let upload = FileUploadSession::new(env.config.clone()).await.unwrap();
    let xfi = upload_bytes(&upload, "f.bin", &vec![0x11; 16 * 1024]).await;
    upload.finalize().await.unwrap();

    let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
    download
        .download_file(&xfi, &env.base_dir.join("o.bin"), FileDownloadOptions::default())
        .await
        .unwrap();
    download.finalize().await.unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 2);

    let ids: Vec<_> = docs.iter().map(|d| d["metrics"]["transfer_id"].as_str().unwrap()).collect();
    assert_ne!(ids[0], ids[1], "each transfer needs its own id");
    let directions: Vec<_> = docs.iter().map(|d| d["metrics"]["direction"].as_str().unwrap()).collect();
    assert!(directions.contains(&"upload") && directions.contains(&"download"));
}

/// A download that ended badly must say so. `finalize()` alone can only ever report `ok`, so a
/// failed transfer has to go through `finalize_with` or every document claims success and the
/// failure-rate signal is silently always zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_failed_download_reports_error_outcome_and_class() {
    let env = TestEnvironment::new().await;

    let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
    download
        .finalize_with(xet_data::telemetry::Outcome::Error, "network")
        .await
        .unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 1, "expected one terminal document, got {docs:#?}");

    let doc = &docs[0];
    assert_envelope(doc, "xet_download_summary");
    assert_eq!(doc["metrics"]["outcome"], "error");
    assert_eq!(doc["metrics"]["error_class"], "network");
    assert_eq!(doc["metrics"]["terminal"], true);
}

/// Cancellation is a user action, so it must not land in the `error` bucket that failure-rate
/// alerts watch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_cancelled_download_is_not_counted_as_an_error() {
    let env = TestEnvironment::new().await;

    let outcome = xet_data::telemetry::outcome_for_class("cancelled");
    assert_eq!(outcome, xet_data::telemetry::Outcome::Cancelled);

    let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
    download.finalize_with(outcome, "cancelled").await.unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs[0]["metrics"]["outcome"], "cancelled");
    assert_eq!(docs[0]["metrics"]["error_class"], "cancelled");
}

/// The `Drop` fallback must fire even when the last reference is released from a thread that is
/// not inside a tokio runtime.
///
/// This is the shape every embedder produces - notably the Python bindings, where the interpreter
/// thread drops the session. A `Handle::try_current()` guard here silently disabled download
/// telemetry entirely in production while every in-process test still passed, because tests drop
/// inside an async block where a runtime context happens to exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_download_session_dropped_off_runtime_still_reports() {
    let env = TestEnvironment::new().await;

    let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
    // A plain OS thread has no ambient tokio runtime, so `Handle::try_current()` fails there.
    std::thread::spawn(move || {
        assert!(
            tokio::runtime::Handle::try_current().is_err(),
            "this test is meaningless if the spawning thread has a runtime context"
        );
        drop(download);
    })
    .join()
    .unwrap();

    let docs = wait_for_docs(|| env.telemetry_docs(), 1).await;
    assert_envelope(&docs[0], "xet_download_summary");
    assert_eq!(docs[0]["metrics"]["outcome"], "dropped");
}

/// A download session dropped without `finalize()` still reports.
///
/// `dropped` rather than `ok` because this session never registered a download: the `Drop` path
/// infers its outcome from progress, and an empty session has completed nothing. A session that
/// transferred everything and skipped `finalize()` reports `ok` instead - see
/// `stream_group_without_finish_reports_ok_when_fully_read` in `xet_pkg`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_dropped_download_session_reports_as_dropped() {
    let env = TestEnvironment::new().await;

    {
        let download = FileDownloadSession::new(env.config.clone(), None).await.unwrap();
        drop(download);
    }

    let docs = wait_for_docs(|| env.telemetry_docs(), 1).await;
    let doc = &docs[0];
    assert_envelope(doc, "xet_download_summary");
    assert_eq!(doc["metrics"]["outcome"], "dropped");
    assert_eq!(doc["metrics"]["terminal"], true);
}

/// An upload session dropped without finalizing reports as aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_dropped_upload_session_reports_as_aborted() {
    let env = TestEnvironment::new().await;

    {
        let upload = FileUploadSession::new(env.config.clone()).await.unwrap();
        upload_bytes(&upload, "a.bin", &vec![0x22; 8 * 1024]).await;
        drop(upload);
    }

    let docs = wait_for_docs(|| env.telemetry_docs(), 1).await;
    let doc = &docs[0];
    assert_envelope(doc, "xet_upload_summary");
    assert_eq!(doc["metrics"]["outcome"], "aborted");
    assert_eq!(doc["metrics"]["finalize_ms"], 0, "an abandoned session never reached finalization");
}

/// A session that finalizes normally and is then dropped must not emit twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_finalize_then_drop_emits_once() {
    let env = TestEnvironment::new().await;

    {
        let session = FileUploadSession::new(env.config.clone()).await.unwrap();
        upload_bytes(&session, "a.bin", &vec![0x33; 8 * 1024]).await;
        session.finalize().await.unwrap();
        // `session` drops here, after finalize already reported.
    }

    // Give any (incorrect) detached Drop emission time to land.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(env.telemetry_docs().len(), 1, "finalize and Drop both emitted");
}

/// Builds an environment with an explicit config, for the gating tests.
async fn env_with_config(
    config: XetConfig,
) -> (xet_client::cas_client::LocalTestServer, Arc<TranslatorConfig>, tempfile::TempDir) {
    let temp = tempfile::TempDir::new().unwrap();
    let ctx = XetContext::with_config(config).unwrap();
    let server = LocalTestServerBuilder::new().start().await;
    let translator = Arc::new(TranslatorConfig::test_server_config(&ctx, server.http_endpoint(), temp.path()).unwrap());
    (server, translator, temp)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_disabled_emits_nothing() {
    // `None` disables through config. The rest are huggingface_hub's opt-outs, read by
    // `XetConfig::new()` and each required to beat an explicit HF_XET_TELEMETRY_ENABLED=1. They are
    // spelled out rather than taken from xet_runtime so a variable dropped from that list fails here.
    let _enabled = EnvVarGuard::set("HF_XET_TELEMETRY_ENABLED", "1");
    for opt_out in [
        None,
        Some("HF_HUB_DISABLE_TELEMETRY"),
        Some("DISABLE_TELEMETRY"),
        Some("DO_NOT_TRACK"),
        Some("HF_HUB_OFFLINE"),
        Some("TRANSFORMERS_OFFLINE"),
    ] {
        let _opt_out = opt_out.map(|var| EnvVarGuard::set(var, "1"));
        let config = match opt_out {
            Some(_) => XetConfig::new(),
            None => {
                let mut config = XetConfig::default();
                config.telemetry.enabled = false;
                config
            },
        };
        let (server, translator, _temp) = env_with_config(config).await;

        let session = FileUploadSession::new(translator).await.unwrap();
        upload_bytes(&session, "a.bin", &vec![0x44; 16 * 1024]).await;
        session.finalize().await.unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(server.telemetry_docs().is_empty(), "telemetry disabled by {opt_out:?} but documents were sent");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_dry_run_emits_nothing() {
    let (server, translator, _temp) = env_with_config(XetConfig::default()).await;

    let session = FileUploadSession::dry_run(translator).await.unwrap();
    upload_bytes(&session, "a.bin", &vec![0x66; 16 * 1024]).await;
    session.finalize().await.unwrap();

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(server.telemetry_docs().is_empty(), "a dry run must not report");
}

/// Every metric value must be a scalar, and none may be null. `serde_json` renders NaN and
/// infinity as null, and one such document poisons the field's type for a consumer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(env)]
async fn test_wire_values_are_all_non_null_scalars() {
    let env = TestEnvironment::new().await;

    let session = FileUploadSession::new(env.config.clone()).await.unwrap();
    // Zero-byte file: the degenerate case most likely to produce a division by zero.
    upload_bytes(&session, "empty.bin", &[]).await;
    session.finalize().await.unwrap();

    let docs = env.telemetry_docs();
    assert_eq!(docs.len(), 1);

    for (key, value) in docs[0]["metrics"].as_object().unwrap() {
        assert!(!value.is_null(), "{key} arrived as null");
        assert!(
            matches!(value, Value::Bool(_) | Value::String(_) | Value::Number(_)),
            "{key} arrived as a non-scalar: {value:?}"
        );
    }
}
