#![cfg(not(target_family = "wasm"))]
//! Regression tests for download stall and tail-straggler recovery (issue #1110 / #1018).
//!
//! Verifies that a trickling or silently stalled HTTP range response is aborted and retried
//! on a fresh TCP connection rather than dragging shard tail throughput down for minutes.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use xet_client::cas_client::{Client, ProgressCallback, RemoteClient, URLProvider};
use xet_client::cas_types::HttpRange;
use xet_core_structures::xorb_object::CompressionScheme;
use xet_core_structures::xorb_object::xorb_format_test_utils::{
    ChunkSize, build_and_verify_xorb_object, build_raw_xorb,
};
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;

struct StaticUrlProvider {
    url: String,
    range: HttpRange,
}

#[async_trait::async_trait]
impl URLProvider for StaticUrlProvider {
    async fn retrieve_url(&self) -> std::result::Result<(String, Vec<HttpRange>), xet_client::ClientError> {
        Ok((self.url.clone(), vec![self.range]))
    }

    async fn refresh_url(&self) -> std::result::Result<(), xet_client::ClientError> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum FirstAttemptFault {
    /// Trickle 64 bytes every 30ms (~2 KB/s) so idle read_timeout never fires.
    Trickle,
    /// Send HTTP 206 headers, then 0 body bytes until the client drops the connection.
    SilentStall,
}

struct MockXorbServer {
    base_url: String,
    straggler_attempts: Arc<AtomicUsize>,
    _handle: tokio::task::JoinHandle<()>,
}

impl MockXorbServer {
    async fn start(xorb_bytes: Arc<Vec<u8>>, fault: FirstAttemptFault) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let straggler_attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = straggler_attempts.clone();

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let xorb_bytes = xorb_bytes.clone();
                let attempts = attempts_clone.clone();

                tokio::spawn(async move {
                    let mut req_buf = [0u8; 4096];
                    let Ok(n) = socket.read(&mut req_buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&req_buf[..n]);
                    let path = req.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("/");

                    let len = xorb_bytes.len();
                    let headers = format!(
                        "HTTP/1.1 206 Partial Content\r\n\
                         Content-Length: {len}\r\n\
                         Content-Range: bytes 0-{}/{len}\r\n\
                         Connection: close\r\n\r\n",
                        len - 1
                    );

                    if path == "/xorb/straggler" {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            if socket.write_all(headers.as_bytes()).await.is_err() {
                                return;
                            }
                            match fault {
                                FirstAttemptFault::Trickle => {
                                    for chunk in xorb_bytes.chunks(64) {
                                        if socket.write_all(chunk).await.is_err() {
                                            return;
                                        }
                                        tokio::time::sleep(Duration::from_millis(30)).await;
                                    }
                                },
                                FirstAttemptFault::SilentStall => {
                                    tokio::time::sleep(Duration::from_secs(60)).await;
                                },
                            }
                            return;
                        }
                    }

                    let _ = socket.write_all(headers.as_bytes()).await;
                    let _ = socket.write_all(&xorb_bytes).await;
                });
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            straggler_attempts,
            _handle: handle,
        }
    }
}

fn build_test_xorb() -> (Vec<u8>, Vec<u8>) {
    let raw_xorb = build_raw_xorb(4, ChunkSize::Fixed(16 * 1024));
    let expected_uncompressed: Vec<u8> = raw_xorb.data.iter().flat_map(|b| b.iter().copied()).collect();
    let serialized = build_and_verify_xorb_object(raw_xorb, CompressionScheme::None);
    let chunks_end = serialized.footer_start.unwrap_or(serialized.serialized_data.len() as u64) as usize;
    (serialized.serialized_data[..chunks_end].to_vec(), expected_uncompressed)
}

fn test_client(endpoint: &str, stall_window: Duration) -> Arc<RemoteClient> {
    let mut config = XetConfig::new();
    config.client.retry_base_delay = Duration::from_millis(10);
    config.client.retry_max_attempts = 3;
    config.client.read_timeout = Duration::from_secs(30);
    config.client.download_stall_window = stall_window;
    let ctx = XetContext::from_external(tokio::runtime::Handle::current(), config);
    RemoteClient::new(ctx, endpoint, &None, "", false, None)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_trickling_range_download_recovers_via_retry() {
    let (xorb_bytes, expected_uncompressed) = build_test_xorb();
    let xorb_len = xorb_bytes.len() as u64;
    let server = MockXorbServer::start(Arc::new(xorb_bytes), FirstAttemptFault::Trickle).await;
    let client = test_client(&server.base_url, Duration::from_millis(150));

    let progress_bytes = Arc::new(AtomicU64::new(0));
    let progress_bytes_cb = progress_bytes.clone();
    let cb: ProgressCallback = Arc::new(move |delta, _completed, _total| {
        progress_bytes_cb.fetch_add(delta, Ordering::Relaxed);
    });

    let permit = client.acquire_download_permit().await.unwrap();
    let provider = Box::new(StaticUrlProvider {
        url: format!("{}/xorb/straggler", server.base_url),
        range: HttpRange::new(0, xorb_len - 1),
    });

    let (data, _offsets) = tokio::time::timeout(
        Duration::from_secs(2),
        client.get_file_term_data(provider, permit, Some(cb), Some(expected_uncompressed.len())),
    )
    .await
    .expect("trickling range download stalled instead of retrying on a fresh connection")
    .unwrap();

    assert_eq!(data.as_ref(), expected_uncompressed.as_slice());
    assert_eq!(server.straggler_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(progress_bytes.load(Ordering::Relaxed), xorb_len);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_silent_stall_range_download_recovers_via_retry() {
    let (xorb_bytes, expected_uncompressed) = build_test_xorb();
    let xorb_len = xorb_bytes.len() as u64;
    let server = MockXorbServer::start(Arc::new(xorb_bytes), FirstAttemptFault::SilentStall).await;
    let client = test_client(&server.base_url, Duration::from_millis(150));

    let permit = client.acquire_download_permit().await.unwrap();
    let provider = Box::new(StaticUrlProvider {
        url: format!("{}/xorb/straggler", server.base_url),
        range: HttpRange::new(0, xorb_len - 1),
    });

    let (data, _offsets) = tokio::time::timeout(
        Duration::from_secs(2),
        client.get_file_term_data(provider, permit, None, Some(expected_uncompressed.len())),
    )
    .await
    .expect("silently stalled range download hung instead of retrying")
    .unwrap();

    assert_eq!(data.as_ref(), expected_uncompressed.as_slice());
    assert_eq!(server.straggler_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tail_straggler_does_not_collapse_shard_tail_throughput() {
    let (xorb_bytes, expected_uncompressed) = build_test_xorb();
    let xorb_len = xorb_bytes.len() as u64;
    let server = MockXorbServer::start(Arc::new(xorb_bytes), FirstAttemptFault::Trickle).await;
    let client = test_client(&server.base_url, Duration::from_millis(150));

    let start = Instant::now();
    let mut handles = Vec::new();
    for i in 0..8 {
        let client = client.clone();
        let url = if i == 7 {
            format!("{}/xorb/straggler", server.base_url)
        } else {
            format!("{}/xorb/fast", server.base_url)
        };
        let expected_len = expected_uncompressed.len();
        handles.push(tokio::spawn(async move {
            let permit = client.acquire_download_permit().await.unwrap();
            let provider = Box::new(StaticUrlProvider {
                url,
                range: HttpRange::new(0, xorb_len - 1),
            });
            client
                .get_file_term_data(provider, permit, None, Some(expected_len))
                .await
                .unwrap()
        }));
    }

    let results = tokio::time::timeout(Duration::from_secs(2), futures::future::try_join_all(handles))
        .await
        .expect("tail straggler collapsed shard tail throughput")
        .unwrap();

    let elapsed = start.elapsed();
    let total_bytes = (expected_uncompressed.len() * 8) as f64;
    let tail_mbps = (total_bytes / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
    eprintln!(
        "tail recovery: 8 xorbs ({:.0} KB) in {:?} ({:.2} MB/s), straggler attempts={}",
        total_bytes / 1024.0,
        elapsed,
        tail_mbps,
        server.straggler_attempts.load(Ordering::SeqCst),
    );

    for (data, _) in results {
        assert_eq!(data.as_ref(), expected_uncompressed.as_slice());
    }
    assert_eq!(server.straggler_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_final_retry_attempt_completes_even_below_min_speed() {
    // A genuinely slow network that stays below download_min_speed on every attempt
    // must still succeed on the final attempt instead of failing permanently.
    let raw_xorb = build_raw_xorb(1, ChunkSize::Fixed(1024));
    let expected_uncompressed: Vec<u8> = raw_xorb.data.iter().flat_map(|b| b.iter().copied()).collect();
    let serialized = build_and_verify_xorb_object(raw_xorb, CompressionScheme::None);
    let chunks_end = serialized.footer_start.unwrap_or(serialized.serialized_data.len() as u64) as usize;
    let xorb_bytes = Arc::new(serialized.serialized_data[..chunks_end].to_vec());
    let xorb_len = xorb_bytes.len() as u64;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = attempts.clone();

    let _handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let xorb_bytes = xorb_bytes.clone();
            let attempts = attempts_clone.clone();
            tokio::spawn(async move {
                let mut req_buf = [0u8; 4096];
                if socket.read(&mut req_buf).await.unwrap_or(0) == 0 {
                    return;
                }
                attempts.fetch_add(1, Ordering::SeqCst);
                let len = xorb_bytes.len();
                let headers = format!(
                    "HTTP/1.1 206 Partial Content\r\n\
                     Content-Length: {len}\r\n\
                     Content-Range: bytes 0-{}/{len}\r\n\
                     Connection: close\r\n\r\n",
                    len - 1
                );
                if socket.write_all(headers.as_bytes()).await.is_err() {
                    return;
                }
                // Deliver ~5 KB/s (well below 32 KB/s floor) on every attempt.
                for chunk in xorb_bytes.chunks(256) {
                    if socket.write_all(chunk).await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
        }
    });

    let mut config = XetConfig::new();
    config.client.retry_base_delay = Duration::from_millis(5);
    // retry_max_attempts is the retry count: 1 retry = 2 total attempts (0 and 1).
    config.client.retry_max_attempts = 1;
    config.client.read_timeout = Duration::from_secs(30);
    config.client.download_stall_window = Duration::from_millis(100);
    let ctx = XetContext::from_external(tokio::runtime::Handle::current(), config);
    let client = RemoteClient::new(ctx, &format!("http://{addr}"), &None, "", false, None);

    let permit = client.acquire_download_permit().await.unwrap();
    let provider = Box::new(StaticUrlProvider {
        url: format!("http://{addr}/xorb/slow"),
        range: HttpRange::new(0, xorb_len - 1),
    });

    let (data, _) = client
        .get_file_term_data(provider, permit, None, Some(expected_uncompressed.len()))
        .await
        .unwrap();

    assert_eq!(data.as_ref(), expected_uncompressed.as_slice());
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_prior_http_error_counts_toward_final_attempt_fallback() {
    // If attempt 0 fails with HTTP 503 and retry_max_attempts == 1, attempt 1 is the
    // true final attempt and must bypass stall detection rather than failing a slow link.
    let raw_xorb = build_raw_xorb(1, ChunkSize::Fixed(1024));
    let expected_uncompressed: Vec<u8> = raw_xorb.data.iter().flat_map(|b| b.iter().copied()).collect();
    let serialized = build_and_verify_xorb_object(raw_xorb, CompressionScheme::None);
    let chunks_end = serialized.footer_start.unwrap_or(serialized.serialized_data.len() as u64) as usize;
    let xorb_bytes = Arc::new(serialized.serialized_data[..chunks_end].to_vec());
    let xorb_len = xorb_bytes.len() as u64;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = attempts.clone();

    let _handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let xorb_bytes = xorb_bytes.clone();
            let attempts = attempts_clone.clone();
            tokio::spawn(async move {
                let mut req_buf = [0u8; 4096];
                if socket.read(&mut req_buf).await.unwrap_or(0) == 0 {
                    return;
                }
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }
                let len = xorb_bytes.len();
                let headers = format!(
                    "HTTP/1.1 206 Partial Content\r\n\
                     Content-Length: {len}\r\n\
                     Content-Range: bytes 0-{}/{len}\r\n\
                     Connection: close\r\n\r\n",
                    len - 1
                );
                if socket.write_all(headers.as_bytes()).await.is_err() {
                    return;
                }
                for chunk in xorb_bytes.chunks(256) {
                    if socket.write_all(chunk).await.is_err() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
        }
    });

    let mut config = XetConfig::new();
    config.client.retry_base_delay = Duration::from_millis(5);
    config.client.retry_max_attempts = 1;
    config.client.read_timeout = Duration::from_secs(30);
    config.client.download_stall_window = Duration::from_millis(100);
    let ctx = XetContext::from_external(tokio::runtime::Handle::current(), config);
    let client = RemoteClient::new(ctx, &format!("http://{addr}"), &None, "", false, None);

    let permit = client.acquire_download_permit().await.unwrap();
    let provider = Box::new(StaticUrlProvider {
        url: format!("http://{addr}/xorb/slow"),
        range: HttpRange::new(0, xorb_len - 1),
    });

    let (data, _) = client
        .get_file_term_data(provider, permit, None, Some(expected_uncompressed.len()))
        .await
        .unwrap();

    assert_eq!(data.as_ref(), expected_uncompressed.as_slice());
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}
