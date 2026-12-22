use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use anyhow::anyhow;
use bytes::Bytes;
use crc_fast::CrcAlgorithm;
use futures::TryStreamExt;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderName, RANGE};
use http::{HeaderValue, Method};
use reqwest::{Body, Response, StatusCode, Url};
use reqwest_middleware::ClientWithMiddleware;
#[cfg(not(target_family = "wasm"))]
use tokio::time::Instant;
use tracing::{debug, error, event, info, instrument, warn};
#[cfg(target_family = "wasm")]
use web_time::Instant;
use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::metadata_shard::file_structs::{FileDataSequenceEntry, FileDataSequenceHeader, MDBFileInfo};
use xet_core_structures::xorb_object::SerializedXorbObject;
use xet_runtime::core::XetContext;

use super::adaptive_concurrency::{
    AdaptiveConcurrencyController, ConnectionPermit, download_controller, upload_controller,
};
use super::auth::AuthConfig;
use super::interface::{ShardUploadProgressCallback, URLProvider};
use super::progress_tracked_streams::{
    DownloadProgressStream, ProgressCallback, StreamProgressReporter, UploadProgressStream,
};
use super::retry_wrapper::{RetryWrapper, RetryableReqwestError};
#[cfg(not(target_family = "wasm"))]
use super::shard_upload_v2::read_shard_upload_ndjson;
#[cfg(not(target_family = "wasm"))]
use super::telemetry::TransferTelemetry;
use super::{Client, INFORMATION_LOG_LEVEL};
use crate::cas_client::ShardUploadProgressType;
use crate::cas_types::{
    BatchQueryReconstructionResponse, Checksum, FileChunkHashesResponse, FileRange, HttpRange, Key,
    QueryReconstructionResponse, QueryReconstructionResponseV2, ShardUploadEvent, UploadShardResponse,
    UploadShardResponseType, UploadXorbResponse, X_RANGE_DIRTY_HEADER, XorbUploadGrant, XorbUploadGrantRequest,
};
#[cfg(not(target_family = "wasm"))]
use crate::common::body_excerpt::read_redacted_body_excerpt;
use crate::common::http_client::{self, Api, request_id_from_response};
use crate::error::{ClientError, Result};

pub const CAS_ENDPOINT: &str = "http://localhost:8080";
pub const PREFIX_DEFAULT: &str = "default";

static FN_CALL_ID: AtomicU64 = AtomicU64::new(1);

/// The 403 replies seen by the attempts of one range download.
#[derive(Default)]
struct ForbiddenReplies {
    /// The number of 403 replies in a row. Each one refreshes the URL, so all but the first were on a refreshed URL.
    consecutive: usize,
    /// The redacted body excerpt of the latest 403 reply, if it had a body.
    last_server_response: Option<String>,
}

pub struct RemoteClient {
    pub(crate) ctx: XetContext,
    endpoint: String,
    dry_run: bool,
    http_client: Arc<ClientWithMiddleware>,
    authenticated_http_client: Arc<ClientWithMiddleware>,
    /// Authenticated client with no read_timeout, used for shard uploads where server-side
    /// processing time scales with file entry count and can exceed the global read_timeout.
    #[cfg(not(target_family = "wasm"))]
    shard_upload_http_client: Arc<ClientWithMiddleware>,
    upload_concurrency_controller: Arc<AdaptiveConcurrencyController>,
    download_concurrency_controller: Arc<AdaptiveConcurrencyController>,
    /// Caches the discovered reconstruction API version (0 = not yet probed, 1 = V1, 2 = V2).
    detected_reconstruction_api_version: AtomicU32,
    /// Caches the discovered shard upload API version (0 = not yet probed, 1 = V1, 2 = V2).
    detected_shard_api_version: AtomicU32,
    /// Per-transfer performance telemetry, or `None` when telemetry is disabled, this is a dry
    /// run, or the endpoint is not http/https. See [`TransferTelemetry::maybe_new`].
    #[cfg(not(target_family = "wasm"))]
    telemetry: Option<Arc<TransferTelemetry>>,
}

impl RemoteClient {
    /// Creates a new RemoteClient with an explicit Unix socket path.
    ///
    /// # Arguments
    /// * `endpoint` - The CAS endpoint URL
    /// * `auth` - Optional authentication configuration
    /// * `session_id` - Session identifier
    /// * `dry_run` - Whether to run in dry-run mode
    /// * `unix_socket_path` - Optional Unix socket path for proxying connections (ignored on non-Unix platforms)
    /// * `custom_headers` - Optional custom headers to include in HTTP requests (should include User-Agent)
    pub fn new_with_socket(
        ctx: XetContext,
        endpoint: &str,
        auth: &Option<AuthConfig>,
        session_id: &str,
        dry_run: bool,
        unix_socket_path: Option<&str>,
        custom_headers: Option<Arc<HeaderMap>>,
    ) -> Arc<Self> {
        let authenticated_http_client = Arc::new(
            http_client::build_auth_http_client(&ctx, auth, session_id, unix_socket_path, custom_headers.clone())
                .unwrap(),
        );

        // Telemetry shares the authenticated client rather than building its own: a second
        // `build_auth_http_client` would create a second `AuthMiddleware` with its own
        // `TokenProvider`, giving telemetry an independent token-refresh cycle against the Hub.
        #[cfg(not(target_family = "wasm"))]
        let telemetry = TransferTelemetry::maybe_new(
            &ctx,
            endpoint,
            session_id,
            dry_run,
            authenticated_http_client.clone(),
            custom_headers.as_deref(),
        );

        Arc::new(Self {
            ctx: ctx.clone(),
            endpoint: endpoint.to_string(),
            dry_run,
            authenticated_http_client,
            http_client: Arc::new(
                http_client::build_http_client(&ctx, session_id, unix_socket_path, custom_headers.clone()).unwrap(),
            ),
            #[cfg(not(target_family = "wasm"))]
            shard_upload_http_client: Arc::new(
                http_client::build_auth_http_client_no_read_timeout(
                    &ctx,
                    auth,
                    session_id,
                    unix_socket_path,
                    custom_headers,
                )
                .unwrap(),
            ),
            upload_concurrency_controller: upload_controller(&ctx, endpoint),
            download_concurrency_controller: download_controller(&ctx, endpoint),
            detected_reconstruction_api_version: AtomicU32::new(0),
            detected_shard_api_version: AtomicU32::new(0),
            #[cfg(not(target_family = "wasm"))]
            telemetry,
        })
    }

    /// Creates a new RemoteClient.
    ///
    /// If `HF_XET_CLIENT_UNIX_SOCKET_PATH` is set in the configuration, this will
    /// automatically use the Unix socket for connections (checked by build_http_client).
    ///
    /// # Arguments
    /// * `endpoint` - The CAS endpoint URL
    /// * `auth` - Optional authentication configuration
    /// * `session_id` - Session identifier
    /// * `dry_run` - Whether to run in dry-run mode
    /// * `custom_headers` - Optional custom headers to include in HTTP requests (should include User-Agent)
    pub fn new(
        ctx: XetContext,
        endpoint: &str,
        auth: &Option<AuthConfig>,
        session_id: &str,
        dry_run: bool,
        custom_headers: Option<Arc<HeaderMap>>,
    ) -> Arc<Self> {
        Self::new_with_socket(ctx, endpoint, auth, session_id, dry_run, None, custom_headers)
    }

    /// Get the endpoint URL.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn http_client(&self) -> Arc<ClientWithMiddleware> {
        self.http_client.clone()
    }

    async fn query_dedup_api(&self, prefix: &str, chunk_hash: &MerkleHash) -> Result<Option<Response>> {
        // The API endpoint now only supports non-batched dedup request and
        let key = Key {
            prefix: prefix.into(),
            hash: *chunk_hash,
        };

        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let url = Url::parse(&format!("{}/v1/chunks/{key}", self.endpoint))?;
        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            prefix,
            %chunk_hash,
            "Starting query_dedup API call",
        );

        let client = self.authenticated_http_client.clone();
        let api_tag = "cas::query_dedup";

        let result = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_429_no_retry()
            .with_expected_404()
            .log_errors_as_info()
            .run(move || client.get(url.clone()).with_extension(Api(api_tag)).send())
            .await;

        if result.as_ref().is_err_and(|e| e.status().is_some()) {
            event!(
                INFORMATION_LOG_LEVEL,
                call_id,
                prefix,
                %chunk_hash,
                result="not_found",
                "Completed query_dedup API call",
            );
            return Ok(None);
        }

        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            prefix,
            %chunk_hash,
            result="found",
            "Completed query_dedup API call",
        );
        Ok(Some(result?))
    }
}

/// Outcome of requesting an upload grant for a xorb.
#[derive(Debug)]
pub(crate) enum XorbUploadGrantResult {
    /// Upload the xorb as described by the grant, then commit it.
    Granted(XorbUploadGrant),
    /// The xorb already exists; nothing needs to be uploaded.
    AlreadyExists,
    /// The server does not offer upload grants; upload through the xorb upload API instead.
    Unavailable,
}

/// Outcome of committing a xorb uploaded through an upload grant.
#[derive(Debug)]
pub(crate) enum XorbCommitResult {
    /// The xorb is stored, either by this commit or because it already existed.
    Committed,
    /// The server has no uploaded data for this grant; request a new grant and upload again.
    GrantNotFound,
}

/// Wraps `callback` so that several uploads of the same data report each byte once: an upload reports progress only
/// past the furthest point any earlier upload reached. A grant upload that fails partway therefore leaves the rest
/// of the progress to the next upload, and a retry of bytes already reported adds nothing.
fn report_each_byte_once(callback: ProgressCallback) -> ProgressCallback {
    let reported = AtomicU64::new(0);
    Arc::new(move |_delta, completed, total| {
        let previous = reported.fetch_max(completed, Ordering::Relaxed);
        if completed > previous {
            callback(completed - previous, completed, total);
        }
    })
}

/// Checksum of serialized xorb data, sent when requesting an upload grant.
pub(crate) fn xorb_checksum(data: &[u8]) -> Checksum {
    Checksum::Crc64Nvme(crc_fast::checksum(CrcAlgorithm::Crc64Nvme, data))
}

/// Result of uploading a xorb through upload grants, with the bytes sent to grant URLs.
enum GrantUploadOutcome {
    /// The xorb is stored; `inserted` is false if it already existed.
    Stored { inserted: bool, n_bytes_uploaded: u64 },
    /// Upload grants did not store this xorb; upload it through the xorb upload API instead.
    Unavailable {
        n_bytes_uploaded: u64,
        reason: GrantFallbackReason,
    },
}

/// Why upload grants did not store a xorb, for telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GrantFallbackReason {
    /// The server does not offer upload grants for this xorb; no grant was issued.
    NotOffered,
    /// Grants were issued, but the grant URL rejected the upload, the commit found no upload, or a later grant
    /// request was refused, until no grant attempts were left.
    Rejected,
    /// Uploading to the grant URL failed with an error that a new grant does not fix, such as a connection error.
    UploadFailed,
}

/// The API a xorb was uploaded through, for telemetry.
#[derive(Debug, Clone, Copy)]
enum XorbUploadPath {
    /// Upload grant, upload to the grant URL, and commit.
    Grant,
    /// `POST /v1/xorbs`.
    Direct,
}

impl RemoteClient {
    /// Records a xorb of `n_bytes` serialized bytes uploaded through `path`, timed from `started_at`.
    fn record_xorb_upload(&self, path: XorbUploadPath, n_bytes: u64, started_at: Instant) {
        #[cfg(not(target_family = "wasm"))]
        if let Some(telemetry) = &self.telemetry {
            let elapsed = started_at.elapsed();
            match path {
                XorbUploadPath::Grant => telemetry.record_grant_xorb_upload(n_bytes, elapsed),
                XorbUploadPath::Direct => telemetry.record_direct_xorb_upload(n_bytes, elapsed),
            }
        }
        #[cfg(target_family = "wasm")]
        let _ = (path, n_bytes, started_at);
    }

    /// Uploads a xorb through the xorb upload API (`/v1/xorbs`). Returns whether the xorb was newly inserted.
    async fn post_xorb(
        &self,
        key: &Key,
        serialized_data: Bytes,
        progress_callback: Option<ProgressCallback>,
        upload_permit: ConnectionPermit,
    ) -> Result<bool> {
        let url = Url::parse(&format!("{}/v1/xorbs/{key}", self.endpoint))?;
        let n_upload_bytes = serialized_data.len() as u64;

        #[cfg(not(target_family = "wasm"))]
        let block_size = self.ctx.config.client.upload_reporting_block_size;

        let mut upload_reporter = StreamProgressReporter::new(n_upload_bytes)
            .with_adaptive_concurrency_reporter(upload_permit.get_partial_completion_reporting_function());
        if let Some(cb) = progress_callback {
            upload_reporter = upload_reporter.with_progress_callback(cb);
        }

        let client = self.authenticated_http_client.clone();

        let api_tag = "cas::upload_xorb";

        let response: UploadXorbResponse = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_connection_permit(upload_permit, Some(n_upload_bytes))
            .run_and_extract_json(move || {
                let url = url.clone();
                let serialized_data = serialized_data.clone();

                let request = {
                    #[cfg(not(target_family = "wasm"))]
                    {
                        let upload_stream = UploadProgressStream::wrap_bytes_as_stream(
                            serialized_data,
                            block_size,
                            upload_reporter.clone(),
                        );
                        client
                            .post(url)
                            .with_extension(Api(api_tag))
                            .header(CONTENT_LENGTH, HeaderValue::from(n_upload_bytes)) // must be set because of streaming
                            .body(Body::wrap_stream(upload_stream))
                    }

                    // reqwest's wasm backend does not support streaming request bodies;
                    // pass the raw Bytes directly (CONTENT_LENGTH is set by reqwest from the body length).
                    #[cfg(target_family = "wasm")]
                    {
                        client.post(url).with_extension(Api(api_tag)).body(serialized_data)
                    }
                };

                request.send()
            })
            .await?;

        // Wasm has no per-chunk progress hook (no streaming body); emit one bulk
        // event after success so the user callback and adaptive-concurrency
        // reporter both observe the full byte count.
        #[cfg(target_family = "wasm")]
        upload_reporter.report_progress(n_upload_bytes as usize);

        Ok(response.was_inserted)
    }

    /// Uploads a xorb by requesting an upload grant, uploading to the grant URL, and committing it.
    ///
    /// A commit that finds no uploaded data for its grant, or a grant URL that rejects the upload with 400 (e.g. S3's
    /// `RequestTimeout` for a stalled body), 403 (e.g. an expired grant), or 409 after retries, starts over with a new
    /// grant, up to `max_xorb_grant_attempts` grants; after the last one the xorb is uploaded through the xorb upload
    /// API instead. Any other failure to upload to the grant URL, such as a connection error, falls back to the xorb
    /// upload API right away, so clients that cannot reach the grant URL still upload. Errors from the grant and
    /// commit requests fail the upload. Every upload holds `upload_permit`'s concurrency slot, which the caller keeps
    /// until the xorb is committed. `progress_callback` must report each byte once across uploads (see
    /// `report_each_byte_once`).
    async fn upload_xorb_through_grants(
        &self,
        key: &Key,
        serialized_data: Bytes,
        progress_callback: &Option<ProgressCallback>,
        upload_permit: &ConnectionPermit,
    ) -> Result<GrantUploadOutcome> {
        let length = serialized_data.len() as u64;
        let checksum = xorb_checksum(&serialized_data);
        let mut n_bytes_uploaded = 0;
        let max_attempts = self.ctx.config.client.max_xorb_grant_attempts;

        let mut attempt = 0;
        loop {
            attempt += 1;
            let grant = match self.request_xorb_upload_grant(&key.prefix, &key.hash, length, checksum).await? {
                XorbUploadGrantResult::Granted(grant) => grant,
                XorbUploadGrantResult::AlreadyExists => {
                    return Ok(GrantUploadOutcome::Stored {
                        inserted: false,
                        n_bytes_uploaded,
                    });
                },
                XorbUploadGrantResult::Unavailable => {
                    return Ok(GrantUploadOutcome::Unavailable {
                        n_bytes_uploaded,
                        reason: if attempt > 1 {
                            GrantFallbackReason::Rejected
                        } else {
                            GrantFallbackReason::NotOffered
                        },
                    });
                },
            };

            let upload_result = self
                .upload_xorb_to_grant(
                    &grant,
                    serialized_data.clone(),
                    progress_callback.clone(),
                    upload_permit.new_transfer().await,
                )
                .await;
            match upload_result {
                Ok(()) => n_bytes_uploaded += length,
                Err(err)
                    if matches!(
                        err.status(),
                        Some(StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN | StatusCode::CONFLICT)
                    ) =>
                {
                    info!(hash=%key.hash, grant_id=grant.id, attempt, status=?err.status(), "Grant URL rejected the upload");
                    if attempt >= max_attempts {
                        return Ok(GrantUploadOutcome::Unavailable {
                            n_bytes_uploaded,
                            reason: GrantFallbackReason::Rejected,
                        });
                    }
                    continue;
                },
                Err(err) => {
                    warn!(hash=%key.hash, grant_id=grant.id, error=%err, "Upload grant URL unreachable, falling back to legacy xorb upload path (may be slower)");
                    return Ok(GrantUploadOutcome::Unavailable {
                        n_bytes_uploaded,
                        reason: GrantFallbackReason::UploadFailed,
                    });
                },
            }

            match self.commit_xorb_upload(&key.prefix, &key.hash, &grant.id).await? {
                XorbCommitResult::Committed => {
                    return Ok(GrantUploadOutcome::Stored {
                        inserted: true,
                        n_bytes_uploaded,
                    });
                },
                XorbCommitResult::GrantNotFound => {
                    info!(hash=%key.hash, grant_id=grant.id, attempt, "Commit found no uploaded data for grant");
                    if attempt >= max_attempts {
                        return Ok(GrantUploadOutcome::Unavailable {
                            n_bytes_uploaded,
                            reason: GrantFallbackReason::Rejected,
                        });
                    }
                },
            }
        }
    }

    /// Requests a grant to upload `length` bytes of serialized xorb data with the given checksum.
    pub(crate) async fn request_xorb_upload_grant(
        &self,
        prefix: &str,
        hash: &MerkleHash,
        length: u64,
        checksum: Checksum,
    ) -> Result<XorbUploadGrantResult> {
        let key = Key {
            prefix: prefix.to_string(),
            hash: *hash,
        };

        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let url = Url::parse(&format!("{}/v1/xorb-grants/{key}", self.endpoint))?;
        event!(INFORMATION_LOG_LEVEL, call_id, prefix, %hash, length, "Starting request_xorb_upload_grant API call");

        let body = Bytes::from(
            serde_json::to_vec(&XorbUploadGrantRequest { length, checksum })
                .map_err(|e| ClientError::Other(format!("failed to serialize upload grant request: {e}")))?,
        );
        let client = self.authenticated_http_client.clone();
        let api_tag = "cas::request_xorb_upload_grant";

        let result = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_expected_404()
            .run_and_process(
                move || {
                    client
                        .post(url.clone())
                        .with_extension(Api(api_tag))
                        .header(CONTENT_TYPE, "application/json")
                        .body(body.clone())
                        .send()
                },
                |resp: Response| async move {
                    match resp.status() {
                        StatusCode::CREATED => resp
                            .json()
                            .await
                            .map(XorbUploadGrantResult::Granted)
                            .map_err(|e| RetryableReqwestError::RetryableError(e.into())),
                        StatusCode::OK => Ok(XorbUploadGrantResult::AlreadyExists),
                        status => Err(RetryableReqwestError::FatalError(ClientError::InvalidResponse(format!(
                            "unexpected upload grant response status {status}"
                        )))),
                    }
                },
            )
            .await;

        let result = match result {
            Err(e) if e.status() == Some(StatusCode::NOT_FOUND) => Ok(XorbUploadGrantResult::Unavailable),
            result => result,
        };

        if let Ok(grant_result) = &result {
            let result = match grant_result {
                XorbUploadGrantResult::Granted(_) => "granted",
                XorbUploadGrantResult::AlreadyExists => "already_exists",
                XorbUploadGrantResult::Unavailable => "unavailable",
            };
            event!(INFORMATION_LOG_LEVEL, call_id, prefix, %hash, result, "Completed request_xorb_upload_grant API call");
        }

        result
    }

    /// Uploads serialized xorb data as described by `grant`.
    ///
    /// The request carries exactly the grant's headers and no CAS credentials. A 412 (Precondition Failed)
    /// response means an earlier attempt already stored the data, so it counts as success. A 409 (Conflict) means an
    /// earlier attempt is still being stored, so it is retried.
    pub(crate) async fn upload_xorb_to_grant(
        &self,
        grant: &XorbUploadGrant,
        data: Bytes,
        progress_callback: Option<ProgressCallback>,
        upload_permit: ConnectionPermit,
    ) -> Result<()> {
        let url = Url::parse(&grant.url)?;
        let method = Method::from_bytes(grant.method.as_bytes())
            .map_err(|_| ClientError::InvalidResponse(format!("invalid upload grant method {}", grant.method)))?;

        let n_upload_bytes = data.len() as u64;
        let mut headers = HeaderMap::with_capacity(grant.headers.len() + 1);
        for (name, value) in &grant.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| ClientError::InvalidResponse(format!("invalid upload grant header name {name}")))?;
            let value = HeaderValue::from_str(value)
                .map_err(|_| ClientError::InvalidResponse(format!("invalid upload grant header value for {name}")))?;
            headers.insert(name, value);
        }
        // must be present since the body is streamed for progress reporting
        // ignored in wasm by browser
        headers
            .entry(CONTENT_LENGTH)
            .or_insert_with(|| HeaderValue::from(n_upload_bytes));

        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            grant_id = grant.id,
            size = n_upload_bytes,
            "Starting upload_xorb_to_grant call"
        );

        #[cfg(not(target_family = "wasm"))]
        let block_size = self.ctx.config.client.upload_reporting_block_size;

        let mut upload_reporter = StreamProgressReporter::new(n_upload_bytes)
            .with_adaptive_concurrency_reporter(upload_permit.get_partial_completion_reporting_function());
        if let Some(cb) = progress_callback {
            upload_reporter = upload_reporter.with_progress_callback(cb);
        }

        let client = self.http_client.clone();
        let api_tag = "cas::upload_xorb_to_grant";

        #[cfg(not(target_family = "wasm"))]
        let reporter = upload_reporter.clone();
        let response = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_connection_permit(upload_permit, Some(n_upload_bytes))
            .with_412_as_success()
            .with_retry_on_409()
            .with_expected_400()
            .with_expected_403()
            .run(move || {
                let request = client
                    .request(method.clone(), url.clone())
                    .with_extension(Api(api_tag))
                    .headers(headers.clone());

                #[cfg(not(target_family = "wasm"))]
                let request = request.body(Body::wrap_stream(UploadProgressStream::wrap_bytes_as_stream(
                    data.clone(),
                    block_size,
                    reporter.clone(),
                )));

                // reqwest's wasm backend does not support streaming request bodies.
                #[cfg(target_family = "wasm")]
                let request = request.body(data.clone());

                request.send()
            })
            .await?;

        let result = match response.status() {
            StatusCode::PRECONDITION_FAILED => "already_uploaded",
            _ => "uploaded",
        };

        // Wasm has no per-chunk progress hook (no streaming body), and a 412 may arrive before the
        // body is fully sent; report all bytes after success.
        upload_reporter.report_progress(n_upload_bytes as usize);

        event!(INFORMATION_LOG_LEVEL, call_id, grant_id = grant.id, result, "Completed upload_xorb_to_grant call");

        Ok(())
    }

    /// Commits a xorb whose data was uploaded through the grant `grant_id`.
    pub(crate) async fn commit_xorb_upload(
        &self,
        prefix: &str,
        hash: &MerkleHash,
        grant_id: &str,
    ) -> Result<XorbCommitResult> {
        let key = Key {
            prefix: prefix.to_string(),
            hash: *hash,
        };

        // Escaping keeps the id in one path segment, but URL parsing still resolves dot segments.
        if matches!(grant_id, "" | "." | "..") {
            return Err(ClientError::InvalidResponse(format!("invalid upload grant id {grant_id:?}")));
        }

        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let url =
            Url::parse(&format!("{}/v1/xorb-commits/{key}/grant/{}", self.endpoint, urlencoding::encode(grant_id)))?;
        event!(INFORMATION_LOG_LEVEL, call_id, prefix, %hash, grant_id, "Starting commit_xorb_upload API call");

        let client = self.authenticated_http_client.clone();
        let api_tag = "cas::commit_xorb_upload";

        let result = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_expected_404()
            .run(move || client.post(url.clone()).with_extension(Api(api_tag)).send())
            .await;

        let result = match result {
            Ok(_) => XorbCommitResult::Committed,
            Err(e) if e.status() == Some(StatusCode::NOT_FOUND) => XorbCommitResult::GrantNotFound,
            Err(e) => return Err(e),
        };

        event!(INFORMATION_LOG_LEVEL, call_id, prefix, %hash, grant_id, result=?result, "Completed commit_xorb_upload API call");

        Ok(result)
    }
}

impl RemoteClient {
    async fn get_reconstruction_impl<T>(
        &self,
        file_id: &MerkleHash,
        bytes_range: Option<FileRange>,
        api_version: &str,
    ) -> Result<Option<T>>
    where
        T: serde::de::DeserializeOwned + 'static,
    {
        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let url = Url::parse(&format!("{}/{api_version}/reconstructions/{}", self.endpoint, file_id.hex()))?;
        let api_tag = match api_version {
            "v1" => "cas::get_reconstruction_v1",
            "v2" => "cas::get_reconstruction_v2",
            _ => {
                return Err(ClientError::InternalError(anyhow!(
                    "unsupported reconstruction API version: {api_version}"
                )));
            },
        };

        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            %file_id,
            ?bytes_range,
            api_version,
            "Starting get_reconstruction API call",
        );

        let client = self.authenticated_http_client.clone();

        let result: Result<T> = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_expected_416()
            .run_and_extract_json(move || {
                let mut request = client.get(url.clone()).with_extension(Api(api_tag));
                if let Some(range) = bytes_range {
                    request = request.header(RANGE, HttpRange::from(range).range_header())
                }
                request.send()
            })
            .await;

        match result {
            Ok(response) => {
                event!(
                    INFORMATION_LOG_LEVEL,
                    call_id,
                    %file_id,
                    ?bytes_range,
                    api_version,
                    "Completed get_reconstruction API call"
                );
                Ok(Some(response))
            },
            Err(ClientError::ReqwestError(ref e, _)) if e.status() == Some(StatusCode::RANGE_NOT_SATISFIABLE) => {
                Ok(None)
            },
            Err(e) => Err(e),
        }
    }

    /// V1 reconstruction: returns per-range presigned URLs.
    pub async fn get_reconstruction_v1(
        &self,
        file_id: &MerkleHash,
        bytes_range: Option<FileRange>,
    ) -> Result<Option<QueryReconstructionResponse>> {
        self.get_reconstruction_impl(file_id, bytes_range, "v1").await
    }

    /// V2 reconstruction: returns per-xorb multi-range fetch descriptors.
    pub async fn get_reconstruction_v2(
        &self,
        file_id: &MerkleHash,
        bytes_range: Option<FileRange>,
    ) -> Result<Option<QueryReconstructionResponseV2>> {
        self.get_reconstruction_impl(file_id, bytes_range, "v2").await
    }

    pub(crate) async fn get_reconstruction_with_version_override(
        &self,
        file_id: &MerkleHash,
        bytes_range: Option<FileRange>,
        forced_version: Option<u32>,
    ) -> Result<Option<QueryReconstructionResponseV2>> {
        // Prefer V2; fall back to V1 on 404/501; persist detected version to
        // avoid repeated fallback attempts.
        let version = match forced_version {
            Some(v) => v,
            None => {
                let detected = self.detected_reconstruction_api_version.load(Ordering::Relaxed);
                if detected != 0 { detected } else { 2 }
            },
        };

        match version {
            2 => match self.get_reconstruction_v2(file_id, bytes_range).await {
                Ok(result) => {
                    if forced_version.is_none() {
                        self.detected_reconstruction_api_version.store(2, Ordering::Relaxed);
                    }
                    Ok(result)
                },
                Err(e)
                    if forced_version.is_none()
                        && matches!(e.status(), Some(StatusCode::NOT_FOUND) | Some(StatusCode::NOT_IMPLEMENTED)) =>
                {
                    info!(status = ?e.status(), "V2 reconstruction not available, falling back to V1");
                    let result = self.get_reconstruction_v1(file_id, bytes_range).await?.map(Into::into);
                    // Store after success to make sure we don't mess up on e.g. network failure.
                    self.detected_reconstruction_api_version.store(1, Ordering::Relaxed);
                    Ok(result)
                },
                Err(e) => Err(e),
            },
            1 => Ok(self.get_reconstruction_v1(file_id, bytes_range).await?.map(Into::into)),
            other => Err(ClientError::InternalError(anyhow!("unsupported reconstruction API version: {other}"))),
        }
    }

    pub(crate) async fn upload_shard_v1(
        &self,
        shard_data: Bytes,
        upload_permit: ConnectionPermit,
        progress_callback: Option<ShardUploadProgressCallback>,
    ) -> Result<Option<MerkleHash>> {
        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let n_upload_bytes = shard_data.len();
        event!(INFORMATION_LOG_LEVEL, call_id, size = n_upload_bytes, "Starting upload_shard API call",);

        let api_tag = "cas::upload_shard";
        let url = Url::parse(&format!("{}/v1/shards", self.endpoint))?;

        #[cfg(not(target_family = "wasm"))]
        let client = self.shard_upload_http_client.clone();

        #[cfg(target_family = "wasm")]
        let client = self.authenticated_http_client.clone();

        let response: UploadShardResponse = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_connection_permit(upload_permit, Some(shard_data.len() as u64))
            .run_and_extract_json(move || {
                client
                    .post(url.clone())
                    .with_extension(Api(api_tag))
                    .body(shard_data.clone())
                    .send()
            })
            .await?;

        let shard_hash = response.shard_hash.map(MerkleHash::from);
        let result = match response.result {
            UploadShardResponseType::Exists => "exists",
            UploadShardResponseType::SyncPerformed => "sync performed",
        };
        event!(INFORMATION_LOG_LEVEL, call_id, size = n_upload_bytes, result, "Completed upload_shard API call",);

        // V1 has no NDJSON progress stream; synthesize transfer + terminal Result so counters
        // (and hub UI) do not remain incomplete after a successful upload / V2→V1 fallback.
        if let Some(cb) = &progress_callback {
            cb(ShardUploadProgressType::Transfer(n_upload_bytes as u64));
            cb(ShardUploadProgressType::Response(&ShardUploadEvent::Result));
        }

        Ok(shard_hash)
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) async fn upload_shard_v2(
        &self,
        shard_data: Bytes,
        upload_permit: ConnectionPermit,
        progress_callback: Option<ShardUploadProgressCallback>,
    ) -> Result<()> {
        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let n_upload_bytes = shard_data.len();
        let api_tag = "cas::upload_shard_v2";
        let url = Url::parse(&format!("{}/v2/shards", self.endpoint))?;

        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            size = n_upload_bytes,
            api_version = "v2",
            "Starting upload_shard API call",
        );

        // Uses `authenticated_http_client` (read timeout enabled). Unlike v1, which needs the
        // no-read-timeout client because server-side validation can be silent for a long time,
        // `/v2/shards` streams NDJSON and the CAS server re-emits the last frame as a heartbeat
        // every ~20s during quiet validation — so the normal client read timeout is sufficient.
        let client = self.authenticated_http_client.clone();

        let block_size = self.ctx.config.client.upload_reporting_block_size;

        // Track reported body bytes so a final failure (e.g. 404 before V1 fallback) can erase
        // them. Retries within this call share `upload_reporter`; StreamProgressReporter's
        // high-water mark already prevents Transfer double-counting across attempts.
        let transferred = Arc::new(AtomicU64::new(0));
        let mut upload_reporter = StreamProgressReporter::new(n_upload_bytes as u64)
            .with_adaptive_concurrency_reporter(upload_permit.get_partial_completion_reporting_function());
        if let Some(cb) = &progress_callback {
            let cb = cb.clone();
            let transferred = transferred.clone();
            upload_reporter = upload_reporter.with_progress_callback(Arc::new(move |delta, _, _| {
                transferred.fetch_add(delta, Ordering::Relaxed);
                cb(ShardUploadProgressType::Transfer(delta));
            }));
        }

        let progress_callback_for_closure = progress_callback.clone();

        // NDJSON parsing runs inside `run_and_process` so `error` frames with
        // `retryable: true` (and transient stream I/O) retry the whole upload via RetryWrapper.
        let result = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_connection_permit(upload_permit, Some(shard_data.len() as u64))
            .run_and_process(
                move || {
                    let upload_stream = UploadProgressStream::wrap_bytes_as_stream(
                        shard_data.clone(),
                        block_size,
                        upload_reporter.clone(),
                    );
                    client
                        .post(url.clone())
                        .with_extension(Api(api_tag))
                        .header(CONTENT_LENGTH, HeaderValue::from(n_upload_bytes)) // must be set because of streaming
                        .body(Body::wrap_stream(upload_stream))
                        .send()
                },
                move |response| read_shard_upload_ndjson(response, progress_callback_for_closure.clone()),
            )
            .await;

        // V1 fallback synthesizes Transfer(full); undo any V2 body progress first.
        if result.is_err() {
            let already_transferred = transferred.load(Ordering::Relaxed);
            if already_transferred > 0
                && let Some(cb) = &progress_callback
            {
                cb(ShardUploadProgressType::DecrementTransfer(already_transferred));
            }
        }

        result?;

        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            size = n_upload_bytes,
            api_version = "v2",
            result = "sync performed",
            "Completed upload_shard API call",
        );

        Ok(())
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) async fn upload_shard_with_version_override(
        &self,
        shard_data: Bytes,
        upload_permit: ConnectionPermit,
        forced_version: Option<u32>,
        progress_callback: Option<ShardUploadProgressCallback>,
    ) -> Result<Option<MerkleHash>> {
        // Prefer V2; fall back to V1 on 404/501; persist detected version to
        // avoid repeated fallback attempts.
        let version = match forced_version {
            Some(v) => v,
            None => {
                let detected = self.detected_shard_api_version.load(Ordering::Relaxed);
                if detected != 0 { detected } else { 2 }
            },
        };

        match version {
            2 => match self
                .upload_shard_v2(shard_data.clone(), upload_permit, progress_callback.clone())
                .await
            {
                // V2's terminal NDJSON frame reports no stored hash; only V1 does.
                Ok(()) => {
                    if forced_version.is_none() {
                        self.detected_shard_api_version.store(2, Ordering::Relaxed);
                    }
                    Ok(None)
                },
                Err(e)
                    if forced_version.is_none()
                        && matches!(e.status(), Some(StatusCode::NOT_FOUND) | Some(StatusCode::NOT_IMPLEMENTED)) =>
                {
                    info!(status = ?e.status(), "V2 shard upload not available, falling back to V1");
                    let fallback_permit = self.upload_concurrency_controller.acquire_connection_permit().await?;
                    let shard_hash = self.upload_shard_v1(shard_data, fallback_permit, progress_callback).await?;
                    // Store after success to make sure we don't mess up on e.g. network failure.
                    self.detected_shard_api_version.store(1, Ordering::Relaxed);
                    Ok(shard_hash)
                },
                Err(e) => Err(e),
            },
            1 => self.upload_shard_v1(shard_data, upload_permit, progress_callback).await,
            other => Err(ClientError::InternalError(anyhow!("unsupported shard upload API version: {other}"))),
        }
    }
}

#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
impl Client for RemoteClient {
    async fn get_reconstruction(
        &self,
        file_id: &MerkleHash,
        bytes_range: Option<FileRange>,
    ) -> Result<Option<QueryReconstructionResponseV2>> {
        let forced_version = self.ctx.config.client.reconstruction_api_version;
        self.get_reconstruction_with_version_override(file_id, bytes_range, forced_version)
            .await
    }

    async fn batch_get_reconstruction(&self, file_ids: &[MerkleHash]) -> Result<BatchQueryReconstructionResponse> {
        let mut url_str = format!("{}/v1/reconstructions?", self.endpoint);
        let mut is_first = true;
        let mut file_id_list = Vec::new();
        for hash in file_ids {
            file_id_list.push(hash.hex());
            if is_first {
                is_first = false;
            } else {
                url_str.push('&');
            }
            url_str.push_str("file_id=");
            url_str.push_str(hash.hex().as_str());
        }
        let url: Url = url_str.parse()?;

        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        info!(call_id, file_ids=?file_id_list, "Starting batch_get_reconstruction API call");

        let api_tag = "cas::batch_get_reconstruction";
        let client = self.authenticated_http_client.clone();

        let response: BatchQueryReconstructionResponse = RetryWrapper::new(self.ctx.clone(), api_tag)
            .run_and_extract_json(move || client.get(url.clone()).with_extension(Api(api_tag)).send())
            .await?;

        info!(call_id,
            file_ids=?file_id_list,
            response_count=response.files.len(),
            "Completed batch_get_reconstruction API call",
        );

        Ok(response)
    }

    async fn acquire_download_permit(&self) -> Result<ConnectionPermit> {
        let permit = self.download_concurrency_controller.acquire_connection_permit().await;
        #[cfg(not(target_family = "wasm"))]
        if let Some(telemetry) = &self.telemetry {
            telemetry.record_concurrency(self.download_concurrency_controller.active_permits());
        }
        permit
    }

    async fn get_file_term_data(
        &self,
        url_info: Box<dyn URLProvider>,
        download_permit: ConnectionPermit,
        progress_callback: Option<ProgressCallback>,
        uncompressed_size_if_known: Option<usize>,
    ) -> Result<(Bytes, Vec<u32>)> {
        let api_tag = "s3::get_range";
        let http_client = self.http_client.clone();
        let url_info = Arc::new(url_info);

        let (_, url_ranges) = url_info.retrieve_url().await?;
        let total_download_bytes: u64 = url_ranges.iter().map(|r| r.length()).sum();

        let mut transfer_reporter = StreamProgressReporter::new(total_download_bytes)
            .with_adaptive_concurrency_reporter(download_permit.get_partial_completion_reporting_function());
        if let Some(cb) = progress_callback {
            transfer_reporter = transfer_reporter.with_progress_callback(cb);
        }

        let max_refreshed_url_403s = self.ctx.config.client.max_refreshed_url_403s.max(1);
        let forbidden_replies = Arc::new(std::sync::Mutex::new(ForbiddenReplies::default()));
        let forbidden_replies_ = forbidden_replies.clone();

        let result = RetryWrapper::new(self.ctx.clone(), api_tag)
            .with_retry_on_403()
            .with_connection_permit(download_permit, None)
            .run_and_process(
                move || {
                    let http_client = http_client.clone();
                    let url_info = url_info.clone();
                    let forbidden_replies = forbidden_replies_.clone();

                    async move {
                        let (url_string, url_ranges) = url_info
                            .retrieve_url()
                            .await
                            .map_err(|e| reqwest_middleware::Error::Middleware(e.into()))?;
                        let url =
                            Url::parse(&url_string).map_err(|e| reqwest_middleware::Error::Middleware(e.into()))?;

                        // RFC 7233 §2.1: single-range uses "bytes=S-E", multi-range uses "bytes=S1-E1,S2-E2,..."
                        let range_header_value = if url_ranges.len() == 1 {
                            url_ranges[0].range_header()
                        } else {
                            let joined = url_ranges
                                .iter()
                                .map(|r| format!("{}-{}", r.start, r.end))
                                .collect::<Vec<_>>()
                                .join(",");
                            format!("bytes={joined}")
                        };

                        #[cfg_attr(target_family = "wasm", allow(unused_mut))]
                        let mut response = http_client
                            .get(url)
                            .header(RANGE, range_header_value)
                            .with_extension(Api(api_tag))
                            .send()
                            .await?;

                        if response.status() != reqwest::StatusCode::FORBIDDEN {
                            forbidden_replies.lock().unwrap().consecutive = 0;
                            return Ok(response);
                        }

                        // A 403 is what an expired presigned URL gets, so the URL is refreshed and the request
                        // retried. A 403 on a URL that was just refreshed has another cause, which the body gives;
                        // after `max_refreshed_url_403s` of them in a row the download fails without more retries.
                        #[cfg(not(target_family = "wasm"))]
                        let server_response = read_redacted_body_excerpt(&mut response).await;
                        #[cfg(target_family = "wasm")]
                        let server_response: Option<String> = None;

                        let request_id = request_id_from_response(&response);
                        let logged_response = server_response.as_deref().unwrap_or("(no response body)");
                        let on_refreshed_url = {
                            let mut forbidden_replies = forbidden_replies.lock().unwrap();
                            forbidden_replies.consecutive += 1;
                            forbidden_replies.consecutive - 1
                        };
                        if on_refreshed_url == 0 {
                            info!(
                                api = api_tag,
                                request_id,
                                server_response = logged_response,
                                "403 (Forbidden) on a presigned URL; refreshing it in case it expired"
                            );
                        } else {
                            warn!(
                                api = api_tag,
                                request_id,
                                consecutive_403s_on_refreshed_url = on_refreshed_url,
                                server_response = logged_response,
                                "403 (Forbidden) on a presigned URL that was just refreshed; this is not an expired URL"
                            );
                        }

                        forbidden_replies.lock().unwrap().last_server_response = server_response;

                        if on_refreshed_url >= max_refreshed_url_403s
                            && let Err(e) = response.error_for_status_ref()
                        {
                            error!(
                                api = api_tag,
                                max_refreshed_url_403s,
                                "Refreshing the presigned URL does not help; failing the range download"
                            );
                            // An error that is not a transport failure ends the retries.
                            return Err(reqwest_middleware::Error::Reqwest(e));
                        }

                        url_info
                            .refresh_url()
                            .await
                            .map_err(|e| reqwest_middleware::Error::Middleware(e.into()))?;

                        Ok(response)
                    }
                },
                move |resp: Response| {
                    let transfer_reporter = transfer_reporter.clone();
                    async move {
                        let content_type = resp
                            .headers()
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();

                        let is_multipart = content_type.contains("multipart/byteranges");

                        if is_multipart {
                            let body = resp
                                .bytes()
                                .await
                                .map_err(|e| RetryableReqwestError::RetryableError(ClientError::from(e)))?;

                            let multipart_parts = crate::cas_client::multipart::parse_multipart_byteranges(&content_type, body)
                                .map_err(RetryableReqwestError::FatalError)?;

                            let mut all_decompressed = Vec::with_capacity(uncompressed_size_if_known.unwrap_or(0));
                            let mut all_chunk_indices = Vec::<u32>::new();
                            let mut total_compressed_bytes = 0u64;

                            for part in multipart_parts {
                                total_compressed_bytes += part.data.len() as u64;

                                let (data, chunk_indices) =
                                    xet_core_structures::xorb_object::deserialize_chunks(&mut std::io::Cursor::new(part.data.as_ref()))
                                        .map_err(|e| {
                                            RetryableReqwestError::RetryableError(ClientError::FormatError(e))
                                        })?;

                                xet_core_structures::xorb_object::append_chunk_segment(
                                    &mut all_decompressed,
                                    &mut all_chunk_indices,
                                    &data,
                                    &chunk_indices,
                                );

                                transfer_reporter.report_progress(total_compressed_bytes as usize);
                            }

                            if let Some(expected) = uncompressed_size_if_known
                                && expected != all_decompressed.len()
                            {
                                return Err(RetryableReqwestError::RetryableError(ClientError::Other(format!(
                                    "get_file_term_data: expected {expected} uncompressed bytes, got {}",
                                    all_decompressed.len()
                                ))));
                            }
                            Ok((Bytes::from(all_decompressed), all_chunk_indices))
                        } else {
                            let incoming_stream = DownloadProgressStream::wrap_stream(
                                resp.bytes_stream().map_err(std::io::Error::other),
                                transfer_reporter,
                            );

                            let capacity = uncompressed_size_if_known.unwrap_or(0);
                            let mut buffer = Vec::with_capacity(capacity);
                            let mut writer = std::io::Cursor::new(&mut buffer);

                            let result = xet_core_structures::xorb_object::deserialize_async::deserialize_chunks_to_writer_from_stream(
                                incoming_stream,
                                &mut writer,
                            )
                            .await;

                            match result {
                                Ok((_compressed_len, chunk_byte_indices)) => {
                                    if let Some(expected) = uncompressed_size_if_known
                                        && expected != buffer.len()
                                    {
                                        return Err(RetryableReqwestError::RetryableError(ClientError::Other(format!(
                                            "get_file_term_data: expected {expected} uncompressed bytes, got {}",
                                            buffer.len()
                                        ))));
                                    }
                                    Ok((Bytes::from(buffer), chunk_byte_indices))
                                },
                                Err(e) => Err(RetryableReqwestError::RetryableError(ClientError::FormatError(e))),
                            }
                        }
                    }
                },
            )
            .await;

        result.map_err(|e| {
            if e.status() != Some(StatusCode::FORBIDDEN) {
                return e;
            }
            // A download failed on a refreshed URL returns the status error as it left the request closure.
            let e = match e {
                ClientError::ReqwestMiddlewareError(reqwest_middleware::Error::Reqwest(e)) => ClientError::from(e),
                e => e,
            };
            match (e, forbidden_replies.lock().unwrap().last_server_response.take()) {
                (ClientError::ReqwestError(e, url), Some(server_response)) => {
                    ClientError::ReqwestError(e, format!("{url}, server response: {server_response}"))
                },
                (e, _) => e,
            }
        })
    }

    #[instrument(skip_all, name = "RemoteClient::get_file_reconstruction", fields(file.hash = file_hash.hex()
    ))]
    async fn get_file_reconstruction_info(
        &self,
        file_hash: &MerkleHash,
    ) -> Result<Option<(MDBFileInfo, Option<MerkleHash>)>> {
        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let url = Url::parse(&format!("{}/v1/reconstructions/{}", self.endpoint, file_hash.hex()))?;
        event!(INFORMATION_LOG_LEVEL, call_id, %file_hash, "Starting get_file_reconstruction_info API call");

        let api_tag = "cas::get_reconstruction_info";
        let client = self.authenticated_http_client.clone();

        let response: QueryReconstructionResponse = RetryWrapper::new(self.ctx.clone(), api_tag)
            .run_and_extract_json(move || client.get(url.clone()).with_extension(Api(api_tag)).send())
            .await?;

        let terms_count = response.terms.len();
        let result = Some((
            MDBFileInfo {
                metadata: FileDataSequenceHeader::new(*file_hash, terms_count, false, false),
                segments: response
                    .terms
                    .into_iter()
                    .map(|ce| {
                        FileDataSequenceEntry::new(ce.hash.into(), ce.unpacked_length, ce.range.start, ce.range.end)
                    })
                    .collect(),
                verification: vec![],
                metadata_ext: None,
            },
            None,
        ));

        event!(INFORMATION_LOG_LEVEL, call_id, %file_hash, terms_count, "Completed get_file_reconstruction_info API call");

        Ok(result)
    }

    async fn query_for_global_dedup_shard(&self, prefix: &str, chunk_hash: &MerkleHash) -> Result<Option<Bytes>> {
        let Some(response) = self.query_dedup_api(prefix, chunk_hash).await? else {
            return Ok(None);
        };

        // query_dedup_api returns once the response headers arrive; the shard itself is the body, read here.
        let start = Instant::now();
        let shard = response.bytes().await?;
        event!(
            INFORMATION_LOG_LEVEL,
            prefix,
            %chunk_hash,
            shard_bytes = shard.len(),
            elapsed_ms = start.elapsed().as_millis() as u64,
            "Downloaded global dedup shard",
        );

        Ok(Some(shard))
    }

    async fn acquire_upload_permit(&self) -> Result<ConnectionPermit> {
        let permit = self.upload_concurrency_controller.acquire_connection_permit().await;
        #[cfg(not(target_family = "wasm"))]
        if let Some(telemetry) = &self.telemetry {
            telemetry.record_concurrency(self.upload_concurrency_controller.active_permits());
        }
        permit
    }

    #[cfg(not(target_family = "wasm"))]
    fn transfer_telemetry(&self) -> Option<Arc<TransferTelemetry>> {
        self.telemetry.clone()
    }

    #[instrument(skip_all, name = "RemoteClient::upload_shard", fields(shard.len = shard_data.len()))]
    async fn upload_shard(
        &self,
        shard_data: Bytes,
        upload_permit: ConnectionPermit,
        progress_callback: Option<ShardUploadProgressCallback>,
    ) -> Result<Option<MerkleHash>> {
        if self.dry_run {
            // Nothing was stored, so there is no hash to report.
            return Ok(None);
        }

        #[cfg(target_family = "wasm")]
        {
            self.upload_shard_v1(shard_data, upload_permit, progress_callback).await
        }

        #[cfg(not(target_family = "wasm"))]
        {
            let forced_version = self.ctx.config.client.shard_api_version;
            self.upload_shard_with_version_override(shard_data, upload_permit, forced_version, progress_callback)
                .await
        }
    }

    #[instrument(skip_all, name = "RemoteClient::upload_xorb", fields(key = Key{prefix : prefix.to_string(), hash : serialized_xorb_object.hash}.to_string(),
                 xorb.len = serialized_xorb_object.serialized_data.len(), xorb.num_chunks = serialized_xorb_object.num_chunks
    ))]
    async fn upload_xorb(
        &self,
        prefix: &str,
        mut serialized_xorb_object: SerializedXorbObject,
        progress_callback: Option<ProgressCallback>,
        upload_permit: ConnectionPermit,
    ) -> Result<u64> {
        let key = Key {
            prefix: prefix.to_string(),
            hash: serialized_xorb_object.hash,
        };

        let call_id = FN_CALL_ID.fetch_add(1, Ordering::Relaxed);
        let n_upload_bytes = serialized_xorb_object.serialized_data.len() as u64;
        event!(
            INFORMATION_LOG_LEVEL,
            call_id,
            prefix,
            hash=%serialized_xorb_object.hash,
            size=n_upload_bytes,
            num_chunks=serialized_xorb_object.num_chunks,
            "Starting upload_xorb API call",
        );

        let serialized_data = Bytes::from(std::mem::take(&mut serialized_xorb_object.serialized_data));

        let (xorb_uploaded, n_bytes_uploaded) = if self.dry_run {
            (true, n_upload_bytes)
        } else if self.ctx.config.client.legacy_direct_xorb_upload {
            let started_at = Instant::now();
            let inserted = self.post_xorb(&key, serialized_data, progress_callback, upload_permit).await?;
            self.record_xorb_upload(XorbUploadPath::Direct, n_upload_bytes, started_at);
            (inserted, n_upload_bytes)
        } else {
            let progress_callback = progress_callback.map(report_each_byte_once);
            let started_at = Instant::now();
            match self
                .upload_xorb_through_grants(&key, serialized_data.clone(), &progress_callback, &upload_permit)
                .await?
            {
                GrantUploadOutcome::Stored {
                    inserted,
                    n_bytes_uploaded,
                } => {
                    // Not inserted means the grant request found the xorb already stored; nothing was uploaded.
                    if inserted {
                        self.record_xorb_upload(XorbUploadPath::Grant, n_upload_bytes, started_at);
                    }
                    (inserted, n_bytes_uploaded)
                },
                GrantUploadOutcome::Unavailable {
                    n_bytes_uploaded,
                    reason,
                } => {
                    debug!(hash=%key.hash, ?reason, "Upload grants did not store xorb; uploading through the xorb upload API");
                    #[cfg(not(target_family = "wasm"))]
                    if reason != GrantFallbackReason::NotOffered
                        && let Some(telemetry) = &self.telemetry
                    {
                        telemetry.record_grant_fallback(reason == GrantFallbackReason::UploadFailed);
                    }
                    #[cfg(target_family = "wasm")]
                    let _ = reason;
                    // Time only the POST, so failed grant attempts do not count against the direct path.
                    let started_at = Instant::now();
                    let inserted = self.post_xorb(&key, serialized_data, progress_callback, upload_permit).await?;
                    self.record_xorb_upload(XorbUploadPath::Direct, n_upload_bytes, started_at);
                    (inserted, n_bytes_uploaded + n_upload_bytes)
                },
            }
        };

        if !xorb_uploaded {
            event!(
                INFORMATION_LOG_LEVEL,
                call_id,
                prefix,
                hash=%serialized_xorb_object.hash,
                result="not_inserted",
                "Completed upload_xorb API call",
            );
        } else {
            event!(
                INFORMATION_LOG_LEVEL,
                call_id,
                prefix,
                hash=%serialized_xorb_object.hash,
                size=n_upload_bytes,
                result="inserted",
                "Completed upload_xorb API call",
            );
        }

        Ok(n_bytes_uploaded)
    }

    #[instrument(skip_all, name = "RemoteClient::get_file_chunk_hashes", fields(file.hash = file_id.hex(), n_ranges = dirty_ranges.len()))]
    async fn get_file_chunk_hashes(
        &self,
        file_id: &MerkleHash,
        dirty_ranges: Vec<FileRange>,
    ) -> Result<FileChunkHashesResponse> {
        if dirty_ranges.is_empty() {
            return Err(ClientError::Other("get_file_chunk_hashes requires at least one dirty range".into()));
        }

        let url = Url::parse(&format!("{}/v2/file-chunk-hashes/{}", self.endpoint, file_id.hex()))?;

        // Multi-range `bytes=A-B,C-D` value. `HttpRange` is inclusive-end and `Display`s as
        // `start-end`; conversion from `FileRange` does the +1/-1 for us.
        let header_value = HeaderValue::from_str(&format!(
            "bytes={}",
            dirty_ranges
                .iter()
                .copied()
                .map(HttpRange::from)
                .map(|r| r.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ))
        .map_err(|err| ClientError::Other(format!("invalid X-Range-Dirty header value: {err}")))?;

        let api_tag = "cas::get_file_chunk_hashes";
        let client = self.authenticated_http_client.clone();

        let response: FileChunkHashesResponse = RetryWrapper::new(self.ctx.clone(), api_tag)
            .run_and_extract_json(move || {
                client
                    .get(url.clone())
                    .header(X_RANGE_DIRTY_HEADER, header_value.clone())
                    .with_extension(Api(api_tag))
                    .send()
            })
            .await?;

        Ok(response)
    }
}

#[cfg(test)]
#[cfg(not(target_family = "wasm"))]
mod tests {
    use tracing_test::traced_test;
    use xet_core_structures::xorb_object::CompressionScheme;
    use xet_core_structures::xorb_object::xorb_format_test_utils::{
        ChunkSize, build_and_verify_xorb_object, build_raw_xorb,
    };

    use super::*;

    #[test]
    fn test_clients_share_controllers_per_ctx_and_endpoint() {
        let ctx = XetContext::default().unwrap();
        let c1 = RemoteClient::new(ctx.clone(), "https://cas-a.example.com", &None, "", false, None);
        let c2 = RemoteClient::new(ctx.clone(), "https://cas-a.example.com", &None, "", false, None);

        // Same ctx + same endpoint: shared upload and download controllers.
        assert!(Arc::ptr_eq(&c1.upload_concurrency_controller, &c2.upload_concurrency_controller));
        assert!(Arc::ptr_eq(&c1.download_concurrency_controller, &c2.download_concurrency_controller));

        // Same ctx, different endpoint: independent controllers.
        let c3 = RemoteClient::new(ctx.clone(), "https://cas-b.example.com", &None, "", false, None);
        assert!(!Arc::ptr_eq(&c1.upload_concurrency_controller, &c3.upload_concurrency_controller));

        // Creating a second endpoint must not evict the first: re-fetching cas-a still shares with c1.
        let c5 = RemoteClient::new(ctx.clone(), "https://cas-a.example.com", &None, "", false, None);
        assert!(Arc::ptr_eq(&c1.upload_concurrency_controller, &c5.upload_concurrency_controller));

        // Different ctx (different session), same endpoint: independent controllers.
        let ctx2 = XetContext::default().unwrap();
        let c4 = RemoteClient::new(ctx2, "https://cas-a.example.com", &None, "", false, None);
        assert!(!Arc::ptr_eq(&c1.upload_concurrency_controller, &c4.upload_concurrency_controller));
    }

    #[ignore = "requires a running CAS server"]
    #[traced_test]
    #[test]
    fn test_basic_put() {
        // Arrange
        let prefix = PREFIX_DEFAULT;
        let raw_xorb = build_raw_xorb(3, ChunkSize::Random(512, 10248));

        let ctx = XetContext::default().unwrap();
        let client = RemoteClient::new(ctx.clone(), CAS_ENDPOINT, &None, "", false, None);

        let xorb_obj = build_and_verify_xorb_object(raw_xorb, CompressionScheme::LZ4);

        // Act
        let result = ctx
            .runtime
            .bridge_sync(async move {
                let permit = client.acquire_upload_permit().await.unwrap();
                client.upload_xorb(prefix, xorb_obj, None, permit).await
            })
            .unwrap();

        // Assert
        assert!(result.is_ok());
    }

    mod xorb_upload_grant {
        use std::collections::HashMap;
        use std::sync::Mutex;
        use std::time::Duration;

        use serde_json::json;
        use wiremock::matchers::{body_json, header, method, path, path_regex};
        use wiremock::{Mock, MockServer, Respond, ResponseTemplate};
        use xet_runtime::config::XetConfig;

        use super::*;
        use crate::cas_types::{Checksum, XorbUploadGrant};

        const TEST_TOKEN: &str = "test-token";

        fn test_hash() -> MerkleHash {
            MerkleHash::from_hex(&"ab".repeat(32)).unwrap()
        }

        fn grant_path() -> String {
            format!("/v1/xorb-grants/{PREFIX_DEFAULT}/{}", test_hash().hex())
        }

        fn test_config() -> XetConfig {
            let mut config = XetConfig::new();
            config.client.retry_base_delay = Duration::from_millis(5);
            config.client.retry_max_attempts = 3;
            config
        }

        fn test_client(endpoint: &str) -> Arc<RemoteClient> {
            test_client_with_config(endpoint, test_config())
        }

        fn test_client_with_config(endpoint: &str, config: XetConfig) -> Arc<RemoteClient> {
            let ctx = XetContext::from_external(tokio::runtime::Handle::current(), config);
            let auth = AuthConfig::maybe_new(Some(TEST_TOKEN.to_string()), None, None);
            RemoteClient::new(ctx, endpoint, &auth, "", false, None)
        }

        fn test_grant(server: &MockServer) -> XorbUploadGrant {
            XorbUploadGrant {
                id: "grant-id".to_string(),
                method: "PUT".to_string(),
                url: format!("{}/upload/xorb-object?signature=abc", server.uri()),
                headers: HashMap::from([
                    ("If-None-Match".to_string(), "*".to_string()),
                    ("x-signed-header".to_string(), "signed-value".to_string()),
                ]),
            }
        }

        #[test]
        fn test_xorb_checksum_matches_crc64nvme_check_value() {
            let Checksum::Crc64Nvme(value) = xorb_checksum(b"123456789");
            assert_eq!(value, 0xAE8B14860A799888);
        }

        #[tokio::test]
        async fn test_request_grant_created() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            Mock::given(method("POST"))
                .and(path(grant_path()))
                .and(header("authorization", format!("Bearer {TEST_TOKEN}").as_str()))
                .and(body_json(json!({"length": 1234, "checksum": {"algo": "crc64nvme", "value": "7"}})))
                .respond_with(ResponseTemplate::new(201).set_body_json(&grant))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let result = client
                .request_xorb_upload_grant(PREFIX_DEFAULT, &test_hash(), 1234, Checksum::Crc64Nvme(7))
                .await
                .unwrap();

            let XorbUploadGrantResult::Granted(received) = result else {
                panic!("expected a grant, got {result:?}");
            };
            assert_eq!(received.id, grant.id);
            assert_eq!(received.method, grant.method);
            assert_eq!(received.url, grant.url);
            assert_eq!(received.headers, grant.headers);
        }

        #[tokio::test]
        async fn test_request_grant_already_exists() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(grant_path()))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let result = client
                .request_xorb_upload_grant(PREFIX_DEFAULT, &test_hash(), 1234, Checksum::Crc64Nvme(7))
                .await
                .unwrap();

            assert!(matches!(result, XorbUploadGrantResult::AlreadyExists), "got {result:?}");
        }

        #[tokio::test]
        async fn test_request_grant_not_found_is_unavailable() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(grant_path()))
                .respond_with(ResponseTemplate::new(404))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let result = client
                .request_xorb_upload_grant(PREFIX_DEFAULT, &test_hash(), 1234, Checksum::Crc64Nvme(7))
                .await
                .unwrap();

            assert!(matches!(result, XorbUploadGrantResult::Unavailable), "got {result:?}");
        }

        #[tokio::test]
        async fn test_request_grant_bad_request_fails() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(grant_path()))
                .respond_with(ResponseTemplate::new(400))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let err = client
                .request_xorb_upload_grant(PREFIX_DEFAULT, &test_hash(), 1234, Checksum::Crc64Nvme(7))
                .await
                .unwrap_err();

            assert_eq!(err.status(), Some(StatusCode::BAD_REQUEST));
        }

        async fn upload_to_grant(
            client: &RemoteClient,
            grant: &XorbUploadGrant,
            data: Bytes,
            progress_callback: Option<ProgressCallback>,
        ) -> Result<()> {
            let permit = client.acquire_upload_permit().await.unwrap();
            client.upload_xorb_to_grant(grant, data, progress_callback, permit).await
        }

        #[tokio::test]
        async fn test_upload_to_grant_sends_signed_request_without_credentials() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            Mock::given(method("PUT"))
                .and(path("/upload/xorb-object"))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;

            let data = Bytes::from(vec![42u8; 100_000]);
            let progress = Arc::new(Mutex::new(Vec::new()));
            let progress_ = progress.clone();
            let callback: ProgressCallback = Arc::new(move |delta, completed, total| {
                progress_.lock().unwrap().push((delta, completed, total));
            });

            let client = test_client(&server.uri());
            upload_to_grant(&client, &grant, data.clone(), Some(callback)).await.unwrap();

            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(request.method.as_str(), "PUT");
            assert_eq!(request.url.path(), "/upload/xorb-object");
            assert_eq!(request.url.query(), Some("signature=abc"));
            assert_eq!(request.body, data);
            for (name, value) in &grant.headers {
                assert_eq!(request.headers.get(name.as_str()).unwrap(), value.as_str());
            }
            assert!(request.headers.get("authorization").is_none());

            let progress = progress.lock().unwrap();
            let reported: u64 = progress.iter().map(|(delta, _, _)| delta).sum();
            assert_eq!(reported, data.len() as u64);
            assert!(progress.iter().all(|(_, _, total)| *total == data.len() as u64));
        }

        #[tokio::test]
        async fn test_upload_to_grant_precondition_failed_is_success() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            Mock::given(method("PUT"))
                .and(path("/upload/xorb-object"))
                .respond_with(ResponseTemplate::new(412))
                .expect(1)
                .mount(&server)
                .await;

            let data = Bytes::from_static(b"xorb");
            let (progress, callback) = progress_recorder();

            let client = test_client(&server.uri());
            upload_to_grant(&client, &grant, data.clone(), Some(callback)).await.unwrap();

            assert_eq!(progress.load(Ordering::Relaxed), data.len() as u64);
        }

        #[tokio::test]
        async fn test_upload_to_grant_precondition_failed_on_retry_is_success() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            Mock::given(method("PUT"))
                .and(path("/upload/xorb-object"))
                .respond_with(ResponseTemplate::new(503))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("PUT"))
                .and(path("/upload/xorb-object"))
                .respond_with(ResponseTemplate::new(412))
                .expect(1)
                .mount(&server)
                .await;

            let data = Bytes::from_static(b"xorb");
            let (progress, callback) = progress_recorder();

            let client = test_client(&server.uri());
            upload_to_grant(&client, &grant, data.clone(), Some(callback)).await.unwrap();

            assert_eq!(progress.load(Ordering::Relaxed), data.len() as u64);
        }

        /// Returns the total bytes reported to the callback and the callback itself.
        fn progress_recorder() -> (Arc<AtomicU64>, ProgressCallback) {
            let progress = Arc::new(AtomicU64::new(0));
            let progress_ = progress.clone();
            let callback: ProgressCallback = Arc::new(move |delta, _, _| {
                progress_.fetch_add(delta, Ordering::Relaxed);
            });
            (progress, callback)
        }

        fn commit_path() -> String {
            format!("/v1/xorb-commits/{PREFIX_DEFAULT}/{}/grant/grant-id", test_hash().hex())
        }

        async fn commit(client: &RemoteClient) -> Result<XorbCommitResult> {
            client.commit_xorb_upload(PREFIX_DEFAULT, &test_hash(), "grant-id").await
        }

        #[tokio::test]
        async fn test_commit_succeeds() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(commit_path()))
                .and(header("authorization", format!("Bearer {TEST_TOKEN}").as_str()))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let result = commit(&client).await.unwrap();

            assert!(matches!(result, XorbCommitResult::Committed), "got {result:?}");
        }

        #[tokio::test]
        async fn test_commit_escapes_grant_id() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(format!("/v1/xorb-commits/{PREFIX_DEFAULT}/{}/grant/..%2Fa%3Fb%23c", test_hash().hex())))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let result = client
                .commit_xorb_upload(PREFIX_DEFAULT, &test_hash(), "../a?b#c")
                .await
                .unwrap();

            assert!(matches!(result, XorbCommitResult::Committed), "got {result:?}");
        }

        #[tokio::test]
        async fn test_commit_rejects_dot_segment_grant_ids() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200))
                .expect(0)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            for grant_id in ["", ".", ".."] {
                let err = client
                    .commit_xorb_upload(PREFIX_DEFAULT, &test_hash(), grant_id)
                    .await
                    .unwrap_err();
                assert!(matches!(err, ClientError::InvalidResponse(_)), "{grant_id:?} got {err:?}");
            }
        }

        #[tokio::test]
        async fn test_commit_not_found_is_grant_not_found() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(commit_path()))
                .respond_with(ResponseTemplate::new(404))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let result = commit(&client).await.unwrap();

            assert!(matches!(result, XorbCommitResult::GrantNotFound), "got {result:?}");
        }

        #[tokio::test]
        async fn test_commit_bad_request_fails() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(commit_path()))
                .respond_with(ResponseTemplate::new(400))
                .expect(1)
                .mount(&server)
                .await;

            let client = test_client(&server.uri());
            let err = commit(&client).await.unwrap_err();

            assert_eq!(err.status(), Some(StatusCode::BAD_REQUEST));
        }

        const ANY_GRANT_PATH: &str = r"^/v1/xorb-grants/default/[0-9a-f]{64}$";
        const ANY_COMMIT_PATH: &str = r"^/v1/xorb-commits/default/[0-9a-f]{64}/grant/grant-id$";
        const ANY_XORB_PATH: &str = r"^/v1/xorbs/default/[0-9a-f]{64}$";

        fn grant_with_id(server: &MockServer, id: &str) -> XorbUploadGrant {
            XorbUploadGrant {
                id: id.to_string(),
                url: format!("{}/upload/{id}?signature=abc", server.uri()),
                ..test_grant(server)
            }
        }

        fn commit_path_pattern(grant_id: &str) -> String {
            format!(r"^/v1/xorb-commits/default/[0-9a-f]{{64}}/grant/{grant_id}$")
        }

        /// Mounts one grant response per id, served in order.
        async fn mount_grants_in_order(server: &MockServer, ids: &[&str]) {
            for id in ids {
                Mock::given(method("POST"))
                    .and(path_regex(ANY_GRANT_PATH))
                    .respond_with(ResponseTemplate::new(201).set_body_json(grant_with_id(server, id)))
                    .up_to_n_times(1)
                    .expect(1)
                    .mount(server)
                    .await;
            }
        }

        async fn mount(
            server: &MockServer,
            http_method: &str,
            path_pattern: &str,
            response: impl Respond + 'static,
            n: u64,
        ) {
            Mock::given(method(http_method))
                .and(path_regex(path_pattern))
                .respond_with(response)
                .expect(n)
                .mount(server)
                .await;
        }

        async fn upload_test_xorb(client: &RemoteClient, progress_callback: Option<ProgressCallback>) -> Result<u64> {
            let xorb = build_and_verify_xorb_object(build_raw_xorb(2, ChunkSize::Fixed(1024)), CompressionScheme::LZ4);
            let permit = client.acquire_upload_permit().await.unwrap();
            client.upload_xorb(PREFIX_DEFAULT, xorb, progress_callback, permit).await
        }

        fn grant_fallbacks(client: &RemoteClient) -> u64 {
            client
                .telemetry
                .as_ref()
                .expect("telemetry is enabled by default")
                .grant_fallbacks()
        }

        fn grant_unreachable(client: &RemoteClient) -> u64 {
            client
                .telemetry
                .as_ref()
                .expect("telemetry is enabled by default")
                .grant_unreachable()
        }

        fn xorb_inserted() -> ResponseTemplate {
            ResponseTemplate::new(200).set_body_json(json!({"was_inserted": true}))
        }

        #[tokio::test]
        async fn test_upload_xorb_through_grant() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(201).set_body_json(&grant), 1).await;
            mount(&server, "PUT", "^/upload/xorb-object$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let (progress, callback) = progress_recorder();
            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, Some(callback)).await.unwrap();

            assert_eq!(progress.load(Ordering::Relaxed), n_bytes);
            assert_eq!(grant_fallbacks(&client), 0);
        }

        #[tokio::test]
        async fn test_upload_xorb_grant_already_exists() {
            let server = MockServer::start().await;
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(200), 1).await;
            mount(&server, "PUT", "^/upload/xorb-object$", ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, None).await.unwrap();

            assert_eq!(n_bytes, 0);
        }

        #[tokio::test]
        async fn test_upload_xorb_falls_back_when_grants_unavailable() {
            let server = MockServer::start().await;
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(404), 2).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 2).await;

            let client = test_client(&server.uri());
            upload_test_xorb(&client, None).await.unwrap();
            // The second xorb requests a grant again.
            upload_test_xorb(&client, None).await.unwrap();
            assert_eq!(grant_fallbacks(&client), 0);
        }

        #[tokio::test]
        async fn test_upload_xorb_falls_back_when_regrant_unavailable() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            Mock::given(method("POST"))
                .and(path_regex(ANY_GRANT_PATH))
                .respond_with(ResponseTemplate::new(201).set_body_json(&grant))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(404), 1).await;
            mount(&server, "PUT", "^/upload/xorb-object$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(404), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let (progress, callback) = progress_recorder();
            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, Some(callback)).await.unwrap();

            // The fallback upload does not report progress a second time, but its bytes count as uploaded.
            assert_eq!(n_bytes, 2 * progress.load(Ordering::Relaxed));
            assert_eq!(grant_fallbacks(&client), 1);
        }

        #[tokio::test]
        async fn test_upload_xorb_holds_permit_until_commit() {
            let server = MockServer::start().await;
            let client = test_client(&server.uri());
            let active_permits = Arc::new(Mutex::new(Vec::new()));
            let recording = |response: ResponseTemplate| {
                let controller = client.upload_concurrency_controller.clone();
                let active_permits = active_permits.clone();
                move |_: &wiremock::Request| {
                    active_permits.lock().unwrap().push(controller.active_permits());
                    response.clone()
                }
            };

            let grant = test_grant(&server);
            mount(&server, "POST", ANY_GRANT_PATH, recording(ResponseTemplate::new(201).set_body_json(&grant)), 2)
                .await;
            mount(&server, "PUT", "^/upload/xorb-object$", recording(ResponseTemplate::new(200)), 2).await;
            Mock::given(method("POST"))
                .and(path_regex(ANY_COMMIT_PATH))
                .respond_with(recording(ResponseTemplate::new(404)))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            mount(&server, "POST", ANY_COMMIT_PATH, recording(ResponseTemplate::new(200)), 1).await;

            upload_test_xorb(&client, None).await.unwrap();

            // Grant, upload, and commit for each of the two grants all run under the one permit.
            assert_eq!(*active_permits.lock().unwrap(), vec![1; 6]);
            assert_eq!(client.upload_concurrency_controller.active_permits(), 0);
        }

        #[tokio::test]
        async fn test_upload_xorb_regrants_when_commit_finds_no_upload() {
            let server = MockServer::start().await;
            mount_grants_in_order(&server, &["grant-1", "grant-2"]).await;
            mount(&server, "PUT", "^/upload/grant-1$", ResponseTemplate::new(200), 1).await;
            mount(&server, "PUT", "^/upload/grant-2$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", &commit_path_pattern("grant-1"), ResponseTemplate::new(404), 1).await;
            mount(&server, "POST", &commit_path_pattern("grant-2"), ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let (progress, callback) = progress_recorder();
            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, Some(callback)).await.unwrap();

            // The re-upload does not report progress a second time, but its bytes count as uploaded.
            assert_eq!(n_bytes, 2 * progress.load(Ordering::Relaxed));
            assert_eq!(grant_fallbacks(&client), 0);
        }

        #[tokio::test]
        async fn test_upload_xorb_falls_back_after_max_grant_attempts() {
            let server = MockServer::start().await;
            let ids = ["grant-1", "grant-2", "grant-3"];
            mount_grants_in_order(&server, &ids).await;
            for id in ids {
                mount(&server, "PUT", &format!("^/upload/{id}$"), ResponseTemplate::new(200), 1).await;
                mount(&server, "POST", &commit_path_pattern(id), ResponseTemplate::new(404), 1).await;
            }
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let client = test_client(&server.uri());
            upload_test_xorb(&client, None).await.unwrap();
            assert_eq!(grant_fallbacks(&client), 1);
            assert_eq!(grant_unreachable(&client), 0);
        }

        #[tokio::test]
        async fn test_upload_xorb_respects_max_grant_attempts_config() {
            let server = MockServer::start().await;
            mount_grants_in_order(&server, &["grant-1"]).await;
            mount(&server, "PUT", "^/upload/grant-1$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", &commit_path_pattern("grant-1"), ResponseTemplate::new(404), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let mut config = test_config();
            config.client.max_xorb_grant_attempts = 1;
            let client = test_client_with_config(&server.uri(), config);
            upload_test_xorb(&client, None).await.unwrap();
            assert_eq!(grant_fallbacks(&client), 1);
        }

        #[tokio::test]
        async fn test_upload_xorb_regrants_when_upload_forbidden() {
            let server = MockServer::start().await;
            mount_grants_in_order(&server, &["grant-1", "grant-2"]).await;
            mount(&server, "PUT", "^/upload/grant-1$", ResponseTemplate::new(403), 1).await;
            mount(&server, "PUT", "^/upload/grant-2$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", &commit_path_pattern("grant-1"), ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", &commit_path_pattern("grant-2"), ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            upload_test_xorb(&client, None).await.unwrap();
        }

        #[tokio::test]
        async fn test_upload_xorb_regrants_when_upload_bad_request() {
            let server = MockServer::start().await;
            mount_grants_in_order(&server, &["grant-1", "grant-2"]).await;
            mount(&server, "PUT", "^/upload/grant-1$", ResponseTemplate::new(400), 1).await;
            mount(&server, "PUT", "^/upload/grant-2$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", &commit_path_pattern("grant-1"), ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", &commit_path_pattern("grant-2"), ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            upload_test_xorb(&client, None).await.unwrap();
        }

        #[tokio::test]
        async fn test_upload_xorb_falls_back_when_every_upload_forbidden() {
            let server = MockServer::start().await;
            let ids = ["grant-1", "grant-2", "grant-3"];
            mount_grants_in_order(&server, &ids).await;
            for id in ids {
                mount(&server, "PUT", &format!("^/upload/{id}$"), ResponseTemplate::new(403), 1).await;
            }
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let (progress, callback) = progress_recorder();
            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, Some(callback)).await.unwrap();

            // Rejected uploads do not count as uploaded, and the fallback upload does not report progress again.
            assert_eq!(n_bytes, progress.load(Ordering::Relaxed));
            assert_eq!(grant_fallbacks(&client), 1);
        }

        #[tokio::test]
        async fn test_upload_xorb_regrants_when_upload_conflict_persists() {
            let server = MockServer::start().await;
            mount_grants_in_order(&server, &["grant-1", "grant-2"]).await;
            // The first attempt plus three retries.
            mount(&server, "PUT", "^/upload/grant-1$", ResponseTemplate::new(409), 4).await;
            mount(&server, "PUT", "^/upload/grant-2$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", &commit_path_pattern("grant-1"), ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", &commit_path_pattern("grant-2"), ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            upload_test_xorb(&client, None).await.unwrap();
        }

        #[tokio::test]
        async fn test_upload_xorb_retries_upload_conflict() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(201).set_body_json(&grant), 1).await;
            Mock::given(method("PUT"))
                .and(path_regex("^/upload/xorb-object$"))
                .respond_with(ResponseTemplate::new(409))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            mount(&server, "PUT", "^/upload/xorb-object$", ResponseTemplate::new(412), 1).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            upload_test_xorb(&client, None).await.unwrap();
        }

        #[tokio::test]
        async fn test_upload_xorb_grant_error_fails_without_fallback() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path_regex(ANY_GRANT_PATH))
                .respond_with(ResponseTemplate::new(500))
                .mount(&server)
                .await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            let err = upload_test_xorb(&client, None).await.unwrap_err();

            assert_eq!(err.status(), Some(StatusCode::INTERNAL_SERVER_ERROR));
        }

        #[tokio::test]
        async fn test_upload_xorb_falls_back_when_upload_fails() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(201).set_body_json(&grant), 1).await;
            mount(&server, "PUT", "^/upload/xorb-object$", ResponseTemplate::new(401), 1).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let (progress, callback) = progress_recorder();
            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, Some(callback)).await.unwrap();

            assert_eq!(n_bytes, progress.load(Ordering::Relaxed));
            assert_eq!(grant_fallbacks(&client), 1);
            assert_eq!(grant_unreachable(&client), 1);
        }

        #[tokio::test]
        async fn test_upload_xorb_falls_back_when_grant_url_unreachable() {
            let server = MockServer::start().await;
            let grant = XorbUploadGrant {
                // Nothing listens on port 1, so the upload fails to connect.
                url: "http://127.0.0.1:1/upload/xorb-object".to_string(),
                ..test_grant(&server)
            };
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(201).set_body_json(&grant), 1).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(200), 0).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let (progress, callback) = progress_recorder();
            let client = test_client(&server.uri());
            let n_bytes = upload_test_xorb(&client, Some(callback)).await.unwrap();

            assert_eq!(n_bytes, progress.load(Ordering::Relaxed));
            assert_eq!(grant_fallbacks(&client), 1);
            assert_eq!(grant_unreachable(&client), 1);
        }

        #[test]
        fn test_report_each_byte_once_reports_past_furthest_upload() {
            let (progress, callback) = progress_recorder();
            let callback = report_each_byte_once(callback);

            // A first upload fails after 40 bytes, and the next upload of the same 100 bytes completes.
            callback(40, 40, 100);
            callback(30, 30, 100);
            callback(30, 60, 100);
            callback(40, 100, 100);

            assert_eq!(progress.load(Ordering::Relaxed), 100);
        }

        #[tokio::test]
        async fn test_upload_xorb_commit_error_fails_without_regrant() {
            let server = MockServer::start().await;
            let grant = test_grant(&server);
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(201).set_body_json(&grant), 1).await;
            mount(&server, "PUT", "^/upload/xorb-object$", ResponseTemplate::new(200), 1).await;
            mount(&server, "POST", ANY_COMMIT_PATH, ResponseTemplate::new(400), 1).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 0).await;

            let client = test_client(&server.uri());
            let err = upload_test_xorb(&client, None).await.unwrap_err();

            assert_eq!(err.status(), Some(StatusCode::BAD_REQUEST));
        }

        #[tokio::test]
        async fn test_upload_xorb_legacy_config_skips_grants() {
            let server = MockServer::start().await;
            mount(&server, "POST", ANY_GRANT_PATH, ResponseTemplate::new(404), 0).await;
            mount(&server, "POST", ANY_XORB_PATH, xorb_inserted(), 1).await;

            let mut config = test_config();
            config.client.legacy_direct_xorb_upload = true;
            let client = test_client_with_config(&server.uri(), config);
            upload_test_xorb(&client, None).await.unwrap();
            assert_eq!(grant_fallbacks(&client), 0);
        }
    }

    mod range_download_forbidden {
        use std::time::Duration;

        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        use xet_runtime::config::XetConfig;

        use super::*;

        const XORB_PATH: &str = "/xorbs/default/abc";
        const URL_SIGNATURE: &str = "url-signature-0123456789";
        const ACCESS_KEY_ID: &str = "AKIAIOSFODNN7EXAMPLE";
        const SIGNATURE_PROVIDED: &str = "fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024";
        const STRING_TO_SIGN_HASH: &str = "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972";

        /// What S3 replies when a presigned request's signature does not match: the body echoes the request.
        fn s3_signature_error_body() -> String {
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SignatureDoesNotMatch</Code>\
                 <Message>The request signature we calculated does not match the signature you provided.</Message>\
                 <AWSAccessKeyId>{ACCESS_KEY_ID}</AWSAccessKeyId>\
                 <StringToSign>AWS4-HMAC-SHA256\n20261218T000000Z\n20261218/us-east-1/s3/aws4_request\n\
                 {STRING_TO_SIGN_HASH}</StringToSign>\
                 <SignatureProvided>{SIGNATURE_PROVIDED}</SignatureProvided>\
                 <CanonicalRequest>GET\n{XORB_PATH}\nX-Amz-Signature={URL_SIGNATURE}</CanonicalRequest>\
                 <RequestId>4442587FB7D0A2F9</RequestId></Error>"
            )
        }

        /// Serves one URL and counts the refreshes asked of it.
        struct TestUrlProvider {
            url: String,
            refreshes: Arc<AtomicU32>,
        }

        #[async_trait::async_trait]
        impl URLProvider for TestUrlProvider {
            async fn retrieve_url(&self) -> Result<(String, Vec<HttpRange>)> {
                Ok((self.url.clone(), vec![HttpRange::new(0, 1023)]))
            }

            async fn refresh_url(&self) -> Result<()> {
                self.refreshes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }

        /// Retries 5 times, as by default, with delays of milliseconds.
        fn test_config() -> XetConfig {
            let mut config = XetConfig::new();
            config.client.retry_base_delay = Duration::from_millis(5);
            config
        }

        /// Like [`test_config`], with a limit of 2 on the 403 replies on refreshed URLs whatever the default is.
        fn test_config_with_limit_of_2() -> XetConfig {
            let mut config = test_config();
            config.client.max_refreshed_url_403s = 2;
            config
        }

        /// Downloads one range of the xorb at `server`. Returns the result and the number of URL refreshes.
        async fn download_range(server: &MockServer, config: XetConfig) -> (Result<(Bytes, Vec<u32>)>, u32) {
            let ctx = XetContext::from_external(tokio::runtime::Handle::current(), config);
            let client = RemoteClient::new(ctx, &server.uri(), &None, "", false, None);

            let refreshes = Arc::new(AtomicU32::new(0));
            let provider = TestUrlProvider {
                url: format!(
                    "{}{XORB_PATH}?X-Amz-Credential={ACCESS_KEY_ID}&X-Amz-Signature={URL_SIGNATURE}",
                    server.uri()
                ),
                refreshes: refreshes.clone(),
            };
            let permit = client.acquire_download_permit().await.unwrap();
            let result = client.get_file_term_data(Box::new(provider), permit, None, None).await;
            (result, refreshes.load(Ordering::Relaxed))
        }

        /// Mounts a 403 reply with `body`, which may be empty, for every request.
        async fn mount_forbidden_always(server: &MockServer, body: &str) {
            Mock::given(method("GET"))
                .and(path(XORB_PATH))
                .respond_with(ResponseTemplate::new(403).set_body_string(body))
                .mount(server)
                .await;
        }

        /// Mounts `times` 403 replies with `body`, which may be empty.
        async fn mount_forbidden(server: &MockServer, body: &str, times: u64) {
            Mock::given(method("GET"))
                .and(path(XORB_PATH))
                .and(header("Range", "bytes=0-1023"))
                .respond_with(ResponseTemplate::new(403).set_body_string(body))
                .up_to_n_times(times)
                .expect(times)
                .mount(server)
                .await;
        }

        async fn mount_xorb(server: &MockServer) -> Bytes {
            let raw_xorb = build_raw_xorb(1, ChunkSize::Fixed(1024));
            let data = raw_xorb.data[0].clone();
            let xorb = build_and_verify_xorb_object(raw_xorb, CompressionScheme::LZ4);
            let chunks_end = xorb.footer_start.map_or(xorb.serialized_data.len(), |n| n as usize);
            Mock::given(method("GET"))
                .and(path(XORB_PATH))
                .respond_with(ResponseTemplate::new(206).set_body_bytes(&xorb.serialized_data[..chunks_end]))
                .mount(server)
                .await;
            data
        }

        fn assert_no_signature_material(text: &str) {
            for secret in [
                URL_SIGNATURE,
                ACCESS_KEY_ID,
                SIGNATURE_PROVIDED,
                STRING_TO_SIGN_HASH,
                "X-Amz-",
            ] {
                assert!(!text.contains(secret), "{secret} in: {text}");
            }
        }

        /// The server's reason for a 403 reaches the log and the final error, without the request details that an
        /// S3 error body echoes and without the URL's query.
        #[tokio::test]
        #[traced_test]
        async fn test_forbidden_body_is_logged_and_returned_redacted() {
            let server = MockServer::start().await;
            mount_forbidden_always(&server, &s3_signature_error_body()).await;

            let (result, _) = download_range(&server, test_config_with_limit_of_2()).await;

            let reason = "SignatureDoesNotMatch: The request signature we calculated does not match the signature you \
                          provided.";
            let err = result.unwrap_err();
            assert_eq!(err.status(), Some(StatusCode::FORBIDDEN));
            assert_eq!(
                err.to_string(),
                format!(
                    "Request error: HTTP status client error (403 Forbidden), domain: {}{XORB_PATH}, server \
                     response: {reason}",
                    server.uri()
                )
            );
            assert_no_signature_material(&err.to_string());
            assert_no_signature_material(&format!("{err:?}"));

            logs_assert(|lines: &[&str]| {
                let with_reason = lines.iter().filter(|line| line.contains(reason)).count();
                if with_reason != 3 {
                    return Err(format!("{with_reason} of 3 replies were logged with the server's reason"));
                }
                lines.iter().for_each(|line| assert_no_signature_material(line));
                Ok(())
            });
        }

        /// The first 403 may be an expired URL and is logged at INFO. A 403 after the refresh is logged at WARN, and
        /// the second of those in a row fails the download: 3 requests where the retries allow 6. This tests the
        /// default limit, so it uses [`test_config`] on purpose.
        #[tokio::test]
        #[traced_test]
        async fn test_forbidden_on_refreshed_urls_warns_then_fails_without_more_retries() {
            let server = MockServer::start().await;
            let body = "Auth failed: ParsingError: expected range header";
            mount_forbidden(&server, body, 3).await;

            let (result, refreshes) = download_range(&server, test_config()).await;

            let err = result.unwrap_err();
            assert_eq!(err.status(), Some(StatusCode::FORBIDDEN));
            assert!(err.to_string().ends_with(&format!(", server response: {body}")), "{err}");
            // The URL is not refreshed for a retry that will not happen.
            assert_eq!(refreshes, 2);

            logs_assert(|lines: &[&str]| {
                let level_of = |message: &str| {
                    let lines = lines.iter().filter(|line| line.contains(message));
                    lines
                        .map(|line| if line.contains(" WARN ") { "WARN" } else { "INFO" })
                        .collect::<Vec<_>>()
                };
                let first = level_of("refreshing it in case it expired");
                let later = level_of("this is not an expired URL");
                if first != ["INFO"] || later != ["WARN"; 2] {
                    return Err(format!("first 403: {first:?}; 403s on a refreshed URL: {later:?}"));
                }
                for n in 1..=2 {
                    let field = format!("consecutive_403s_on_refreshed_url={n} ");
                    if !lines.iter().any(|line| line.contains(&field) && line.contains(body)) {
                        return Err(format!("no line with {field}and the server's reason"));
                    }
                }
                Ok(())
            });
            assert!(logs_contain("Refreshing the presigned URL does not help; failing the range download"));
            assert!(!logs_contain("No more retries"));
        }

        /// `max_refreshed_url_403s` sets how many 403s on refreshed URLs fail the download; below 1 counts as 1, and
        /// above `retry_max_attempts` the retries run out first, as they did before the limit existed.
        #[tokio::test]
        #[traced_test]
        async fn test_max_refreshed_url_403s() {
            // max_refreshed_url_403s, requests, URL refreshes. Out of retries, the last 403 has refreshed the URL too.
            for (max_refreshed_url_403s, n_requests, n_refreshes) in
                [(0, 2, 1), (1, 2, 1), (3, 4, 3), (5, 6, 5), (usize::MAX, 6, 6)]
            {
                let server = MockServer::start().await;
                mount_forbidden(&server, "denied", n_requests).await;

                let mut config = test_config();
                config.client.max_refreshed_url_403s = max_refreshed_url_403s;
                let (result, refreshes) = download_range(&server, config).await;

                let err = result.unwrap_err().to_string();
                assert!(err.ends_with(", server response: denied"), "{max_refreshed_url_403s}: {err}");
                assert_eq!(refreshes, n_refreshes, "{max_refreshed_url_403s}");
                server.verify().await;
            }
            assert!(logs_contain("No more retries"));
        }

        /// A 403 with no body is reported as it was before.
        #[tokio::test]
        #[traced_test]
        async fn test_forbidden_without_body_keeps_plain_error() {
            let server = MockServer::start().await;
            mount_forbidden_always(&server, "").await;

            let (result, _) = download_range(&server, test_config_with_limit_of_2()).await;

            let err = result.unwrap_err();
            assert!(matches!(&err, ClientError::ReqwestError(_, _)), "{err:?}");
            assert_eq!(
                err.to_string(),
                format!("Request error: HTTP status client error (403 Forbidden), domain: {}{XORB_PATH}", server.uri())
            );
            assert!(logs_contain("server_response=\"(no response body)\""));
        }

        /// An expired URL still recovers: one 403, one refresh, then the data, with nothing logged above INFO.
        #[tokio::test]
        #[traced_test]
        async fn test_expired_url_recovers_after_refresh() {
            let server = MockServer::start().await;
            mount_forbidden(&server, "Request has expired", 1).await;
            let data = mount_xorb(&server).await;

            let (result, refreshes) = download_range(&server, test_config()).await;

            let (bytes, chunk_byte_indices) = result.unwrap();
            assert_eq!(bytes, data);
            assert_eq!(chunk_byte_indices, [0, 1024]);
            assert_eq!(refreshes, 1);
            assert!(logs_contain("server_response=\"Request has expired\""));
            assert!(!logs_contain(" WARN "));
            assert!(!logs_contain(" ERROR "));
        }

        /// One 403 on a refreshed URL is below the default limit, so the download goes on to succeed. This tests the
        /// default limit, so it uses [`test_config`] on purpose.
        #[tokio::test]
        async fn test_one_forbidden_on_refreshed_url_still_recovers() {
            let server = MockServer::start().await;
            mount_forbidden(&server, "", 2).await;
            let data = mount_xorb(&server).await;

            let (result, refreshes) = download_range(&server, test_config()).await;

            assert_eq!(result.unwrap().0, data);
            assert_eq!(refreshes, 2);
        }
    }
}
