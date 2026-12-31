use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use reqwest::{Error as ReqwestError, Response, StatusCode};
use tokio::sync::Mutex;
use tokio_retry::RetryIf;
use tokio_retry::strategy::{ExponentialBackoff, jitter};
use tracing::{error, info};
use xet_runtime::core::XetContext;

use super::adaptive_concurrency::ConnectionPermit;
use crate::common::http_client::{request_id_from_response, strip_url_query};
use crate::error::{ClientError, Result};

#[derive(Debug)]
pub enum RetryableReqwestError {
    FatalError(ClientError),
    RetryableError(ClientError),
}

struct ConnectionPermitInfo {
    permit: Option<ConnectionPermit>,
    transfer_size_if_known: Option<u64>,
}

pub struct RetryWrapper {
    max_attempts: usize,
    base_delay: Duration,
    max_duration: Duration,
    no_retry_on_429: bool,
    retry_on_403: bool,
    retry_on_409: bool,
    expected_400: bool,
    expected_403: bool,
    expected_416: bool,
    expected_404: bool,
    precondition_failed_as_success: bool,
    log_errors_as_info: bool,
    api_tag: &'static str,
    connection_permit: Option<Mutex<ConnectionPermitInfo>>,
}

impl RetryWrapper {
    pub fn new(ctx: XetContext, api_tag: &'static str) -> Self {
        let max_attempts = ctx.config.client.retry_max_attempts;
        let base_delay = ctx.config.client.retry_base_delay;
        let max_duration = ctx.config.client.retry_max_duration;
        Self {
            max_attempts,
            base_delay,
            max_duration,
            no_retry_on_429: false,
            retry_on_403: false,
            retry_on_409: false,
            expected_400: false,
            expected_403: false,
            expected_416: false,
            expected_404: false,
            precondition_failed_as_success: false,
            log_errors_as_info: false,
            api_tag,
            connection_permit: None,
        }
    }

    pub fn with_max_attempts(mut self, attempts: usize) -> Self {
        self.max_attempts = attempts;
        self
    }

    pub fn with_base_delay(mut self, delay: Duration) -> Self {
        self.base_delay = delay;
        self
    }

    pub fn with_max_duration(mut self, duration: Duration) -> Self {
        self.max_duration = duration;
        self
    }

    pub fn with_429_no_retry(mut self) -> Self {
        self.no_retry_on_429 = true;
        self
    }

    pub fn with_retry_on_403(mut self) -> Self {
        self.retry_on_403 = true;
        self
    }

    /// Retry 409 (Conflict) responses, e.g. a conditional write that conflicts with an earlier attempt that is
    /// still completing.
    pub fn with_retry_on_409(mut self) -> Self {
        self.retry_on_409 = true;
        self
    }

    /// Mark 400 responses as expected (e.g. a storage provider's request timeout on an upload grant, which the caller
    /// replaces). A 400 is returned as a fatal error, logged as info, and not reported to the connection permit as a
    /// failed transfer.
    pub fn with_expected_400(mut self) -> Self {
        self.expected_400 = true;
        self
    }

    /// Mark 403 responses as expected (e.g. an expired upload grant that the caller replaces). A 403 is returned as
    /// a fatal error, logged as info, and not reported to the connection permit as a failed transfer.
    pub fn with_expected_403(mut self) -> Self {
        self.expected_403 = true;
        self
    }

    pub fn with_expected_416(mut self) -> Self {
        self.expected_416 = true;
        self
    }

    /// Mark 404 responses as expected (e.g. `query_dedup` cache miss). When set,
    /// a 404 is still returned as a fatal (non-retried) error to the caller — which is
    /// usually handled by the caller converting it to `Ok(None)` — but it is logged as
    /// a cache miss instead of the misleading `"Fatal Error"`.
    pub fn with_expected_404(mut self) -> Self {
        self.expected_404 = true;
        self
    }

    /// Treat 412 (Precondition Failed) responses as success, for conditional uploads where a 412 means an
    /// earlier attempt already stored the data. The response is passed to the caller and reported to the
    /// connection permit as a completed transfer.
    pub fn with_412_as_success(mut self) -> Self {
        self.precondition_failed_as_success = true;
        self
    }

    pub fn log_errors_as_info(mut self) -> Self {
        self.log_errors_as_info = true;
        self
    }

    pub fn with_connection_permit(mut self, permit: ConnectionPermit, transfer_size_if_known: Option<u64>) -> Self {
        self.connection_permit = Some(Mutex::new(ConnectionPermitInfo {
            permit: Some(permit),
            transfer_size_if_known,
        }));
        self
    }
}

impl std::fmt::Debug for RetryWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetryWrapper")
            .field("max_attempts", &self.max_attempts)
            .field("base_delay", &self.base_delay)
            .field("max_duration", &self.max_duration)
            .field("no_retry_on_429", &self.no_retry_on_429)
            .field("retry_on_403", &self.retry_on_403)
            .field("retry_on_409", &self.retry_on_409)
            .field("expected_400", &self.expected_400)
            .field("expected_403", &self.expected_403)
            .field("expected_416", &self.expected_416)
            .field("expected_404", &self.expected_404)
            .field("precondition_failed_as_success", &self.precondition_failed_as_success)
            .field("log_errors_as_info", &self.log_errors_as_info)
            .field("api_tag", &self.api_tag)
            .field("has_connection_permit", &self.connection_permit.is_some())
            .finish()
    }
}

impl RetryWrapper {
    fn process_error_response(&self, try_idx: usize, err: reqwest_middleware::Error) -> RetryableReqwestError {
        let api = &self.api_tag;

        let process_error = |txt, log_as_info, err: reqwest_middleware::Error| {
            let err = match err {
                reqwest_middleware::Error::Reqwest(e) => reqwest_middleware::Error::Reqwest(strip_url_query(e)),
                e => e,
            };
            let msg = {
                if try_idx > 0 {
                    format!("{txt}: {api} api call failed (retry {try_idx}): {err}")
                } else {
                    format!("{txt}: {api} api call failed: {err}")
                }
            };

            info!(api = self.api_tag, "Connection attempt {}/{}", try_idx + 1, self.max_attempts);

            if self.log_errors_as_info || log_as_info {
                info!("{msg}");
            } else {
                error!("{msg}");
            }

            ClientError::from(err)
        };

        // Here's the retry logic.
        match on_request_failure(&err) {
            Some(Retryable::Fatal) => {
                let cas_err = process_error("Fatal Client Error", false, err);
                RetryableReqwestError::FatalError(cas_err)
            },
            Some(Retryable::Transient) => {
                let cas_err = process_error("Retryable Client Error", true, err);
                RetryableReqwestError::RetryableError(cas_err)
            },
            None => {
                let cas_err = process_error("Unknown Client Error", true, err);
                RetryableReqwestError::FatalError(cas_err)
            },
        }
    }

    fn process_ok_response(
        &self,
        try_idx: usize,
        resp: Response,
    ) -> std::result::Result<Response, RetryableReqwestError> {
        let request_id = request_id_from_response(&resp).to_owned();

        let retry_str = if try_idx == 0 {
            String::default()
        } else {
            format!(", retry {try_idx}")
        };

        let api = &self.api_tag;

        // Log the errors and create a message string with the information in it to expose to users.
        let process_error = |context, err: ReqwestError, log_as_info| {
            let err = strip_url_query(err);
            if self.log_errors_as_info || log_as_info {
                info!("{context}: {api:?} api call failed (request id {request_id}{retry_str}): {err}");
            } else {
                error!("{context}: {api:?} api call failed (request id {request_id}{retry_str}): {err}");
            }
            ClientError::from(err)
        };

        if resp.status() == StatusCode::PRECONDITION_FAILED && self.precondition_failed_as_success {
            info!(
                "Request Success: {api} api call returned 412 (request id {request_id}{retry_str}), treated as success."
            );
            return Ok(resp);
        }

        let retriability = default_on_request_success(&resp);

        match (resp.error_for_status(), retriability) {
            (Err(e), Some(Retryable::Fatal)) => {
                // Intercept the forbidden condition if retry on 403 is enabled.
                if e.status() == Some(StatusCode::FORBIDDEN) && self.retry_on_403 {
                    let cas_err = process_error("Retry on 403 (Forbidden) enabled)", e, true);
                    Err(RetryableReqwestError::RetryableError(cas_err))
                } else if e.status() == Some(StatusCode::CONFLICT) && self.retry_on_409 {
                    let cas_err = process_error("Retry on 409 (Conflict) enabled", e, true);
                    Err(RetryableReqwestError::RetryableError(cas_err))
                } else if e.status() == Some(StatusCode::BAD_REQUEST) && self.expected_400 {
                    let cas_err = process_error("Bad Request", e, true);
                    Err(RetryableReqwestError::FatalError(cas_err))
                } else if e.status() == Some(StatusCode::FORBIDDEN) && self.expected_403 {
                    let cas_err = process_error("Forbidden", e, true);
                    Err(RetryableReqwestError::FatalError(cas_err))
                } else if e.status() == Some(StatusCode::RANGE_NOT_SATISFIABLE) && self.expected_416 {
                    let cas_err = process_error("Reached end of reconstruction 416 (Range Not Satisfiable)", e, true);
                    Err(RetryableReqwestError::FatalError(cas_err))
                } else if e.status() == Some(StatusCode::NOT_FOUND) && self.expected_404 {
                    let cas_err = process_error("Not Found (cache miss)", e, true);
                    Err(RetryableReqwestError::FatalError(cas_err))
                } else {
                    let cas_err = process_error("Fatal Error", e, false);
                    Err(RetryableReqwestError::FatalError(cas_err))
                }
            },
            (Err(e), Some(Retryable::Transient)) => {
                if e.status() == Some(StatusCode::TOO_MANY_REQUESTS) && self.no_retry_on_429 {
                    let cas_err = process_error("Too Many Requests (retry on 429 disabled)", e, false);
                    Err(RetryableReqwestError::FatalError(cas_err))
                } else if e.status() == Some(StatusCode::NOT_IMPLEMENTED) {
                    // 501 is permanent -- the server won't implement this on retry.
                    let cas_err = process_error("Not Implemented", e, true);
                    Err(RetryableReqwestError::FatalError(cas_err))
                } else {
                    let cas_err = process_error("Retryable Error", e, true);
                    Err(RetryableReqwestError::RetryableError(cas_err))
                }
            },
            (Err(e), None) => {
                // I don't believe this case should ever happen, but it's an external library
                // so let's handle it semi-gracefully.
                let cas_err = process_error("Unknown Error", e, false);
                Err(RetryableReqwestError::FatalError(cas_err))
            },

            (Ok(result), _) => {
                // Not an error, so just log a successful request.
                info!("Request Success: {api} api call succeeded (request id {request_id}{retry_str}).");
                Ok(result)
            },
        }
    }

    /// Run a connection and process the result, retrying on transient errors or if the process_fn returns a retryable
    /// error.
    ///
    /// The `make_request` function returns a future that resolves to a Result<Response> object as is returned by the
    /// client middleware. For example, `|| client.clone().get(url).send()` returns a future (as `send()` is async)
    /// that will then be evaluated to get the response.
    ///
    /// Partial progress reporting is handled by [StreamProgressReporter]: use
    /// `.with_adaptive_concurrency_reporter(permit.get_partial_completion_reporting_function())` and
    /// optionally `.with_progress_callback(user_callback)`.
    ///
    /// The process_fn takes a successful response and returns a future that evaluates that response. A successful
    /// response is defined as the make_request future evaluating to an Ok() result and the enclosed Response having
    /// OK status. Given such a response, the process_fn returns a future that processes the response into an object
    /// of type `Result<T, RetryableRequestError>`
    ///
    /// RetryableRequestError is an enum containing either a FatalError, in which case it cannot be retried and is
    /// passed on, or a RetryableError, in which case the entire request is retried from the start.
    pub async fn run_and_process<T, ReqFut, ReqFn, ProcFut, ProcFn>(
        self,
        make_request: ReqFn,
        process_fn: ProcFn,
    ) -> Result<T>
    where
        ReqFn: Fn() -> ReqFut + Send + Sync + 'static,
        ReqFut: std::future::Future<Output = std::result::Result<Response, reqwest_middleware::Error>> + 'static,
        ProcFn: Fn(Response) -> ProcFut + Send + 'static,
        ProcFut: Future<Output = std::result::Result<T, RetryableReqwestError>> + 'static,
    {
        // Set by an attempt whose reply carried Retry-After.  tokio-retry asks the strategy for the next delay only
        // after an attempt fails, so the delay is the longer of the backoff and that Retry-After.  The delay runs
        // before the next attempt's transfer_starting(), so it is not counted in the retried transfer's RTT.
        let retry_after_wait = Arc::new(std::sync::Mutex::new(None::<Duration>));
        let strategy = {
            let retry_after_wait = retry_after_wait.clone();
            exponential_retry_delays(self.base_delay, self.max_attempts, self.max_duration)
                .map(jitter)
                .map(move |delay| delay.max(retry_after_wait.lock().unwrap().take().unwrap_or_default()))
        };

        info!(retry=?self, "Retry strategy");

        // Move self (which is consumable) into an arc that can be passed into this.
        // This allows the code to be a bit better.
        let self_ = Arc::new(self);
        let try_count = AtomicUsize::new(0);

        let retry_info = Arc::new((make_request, process_fn, try_count, self_.clone(), retry_after_wait));

        let result = RetryIf::spawn(
            strategy,
            move || {
                let retry_info = retry_info.clone();

                async move {
                    let (make_request, process_fn, try_count, self_, retry_after_wait) = retry_info.as_ref();

                    if let Some(p) = &self_.connection_permit
                        && let Some(p) = p.lock().await.permit.as_ref()
                    {
                        p.transfer_starting().await;
                    }

                    let resp_result = make_request().await;
                    let try_idx = try_count.fetch_add(1, Ordering::Relaxed);

                    // Process the result to check status codes for error conditions, and
                    // possibly retry.
                    let mut retry_after = None;
                    let checked_result = match resp_result {
                        Err(e) => Err(self_.process_error_response(try_idx, e)),
                        Ok(resp) => {
                            // Capped here, so that the retry wait and the controller's hold both see the same
                            // bounded value.
                            retry_after = retry_after_from_response(&resp).map(|d| d.min(self_.max_duration));
                            self_.process_ok_response(try_idx, resp)
                        },
                    };

                    // reply_bytes is ignored if the size was specified earlier, as in the case for upload.
                    let (reply_bytes, processing_result) = match checked_result {
                        Ok(ok_response) => {
                            // Got an okay response, so now we can run the processing function.
                            let reply_bytes = ok_response.content_length().unwrap_or(0);
                            let prosess_fn_result = process_fn(ok_response).await;
                            (reply_bytes, prosess_fn_result)
                        },
                        Err(e) => (0, Err(e)),
                    };

                    // Now, possibly adjust the connection permit.
                    if let Some(permit_holder) = &self_.connection_permit {
                        let mut permit_info = permit_holder.lock().await;

                        match &processing_result {
                            Ok(_) => {
                                if let Some(permit) = permit_info.permit.take() {
                                    permit
                                        .report_completion(
                                            permit_info.transfer_size_if_known.unwrap_or(reply_bytes),
                                            true,
                                        )
                                        .await;
                                }
                            },
                            Err(RetryableReqwestError::FatalError(e))
                                if (self_.expected_400 && e.status() == Some(StatusCode::BAD_REQUEST))
                                    || (self_.expected_403 && e.status() == Some(StatusCode::FORBIDDEN)) =>
                            {
                                // Dropping the permit without reporting keeps the expected 400 or 403 out of the
                                // concurrency statistics.
                                permit_info.permit.take();
                            },
                            Err(RetryableReqwestError::FatalError(_)) => {
                                if let Some(permit) = permit_info.permit.take() {
                                    permit.report_completion(0, false).await;
                                }
                            },
                            Err(RetryableReqwestError::RetryableError(e)) => {
                                if let Some(permit) = permit_info.permit.as_ref() {
                                    if e.status() == Some(StatusCode::TOO_MANY_REQUESTS) {
                                        permit.report_rate_limited(retry_after).await;
                                    } else {
                                        permit.report_retryable_failure().await;
                                    }
                                }
                            },
                        }
                    }

                    if let (Err(RetryableReqwestError::RetryableError(_)), Some(retry_after)) =
                        (&processing_result, retry_after)
                    {
                        info!(api = self_.api_tag, "Retry-After: any retry waits at least {retry_after:?}");
                        *retry_after_wait.lock().unwrap() = Some(retry_after);
                    }

                    processing_result
                }
            },
            |err: &RetryableReqwestError| matches!(err, RetryableReqwestError::RetryableError(_)),
        )
        .await;

        match result {
            Ok(r) => Ok(r),
            Err(RetryableReqwestError::FatalError(e)) => {
                // This would already have been logged, so no need to report on it here.
                Err(e)
            },
            Err(RetryableReqwestError::RetryableError(e)) => {
                // Retries exhausted - report failure on the permit if present
                if let Some(permit_holder) = &self_.connection_permit {
                    let mut permit_info = permit_holder.lock().await;
                    if let Some(permit) = permit_info.permit.take() {
                        permit.report_completion(0, false).await;
                    }
                }

                // Log this here, as this is aborting things.
                if self_.log_errors_as_info {
                    info!("No more retries; aborting: {e}");
                } else {
                    error!("No more retries; aborting: {e}");
                }

                Err(e)
            },
        }
    }

    /// Run a connection and process the result as a json blob, retrying on transient errors or on issues parsing the
    /// json blob.
    ///
    /// The `make_request` function returns a future that
    /// resolves to a Result<Response> object as is returned by the client middleware.  For example,
    /// `|| client.clone().get(url).send()` returns a future (as `send()` is async) that will then be
    /// evaluated to get the response.
    ///
    /// This functions acts just like the json() function on a client response, but retries the entire connection on
    /// transient errors.
    pub async fn run_and_extract_json<JsonDest, ReqFn, ReqFut>(self, make_request: ReqFn) -> Result<JsonDest>
    where
        JsonDest: for<'de> serde::Deserialize<'de>,
        ReqFn: Fn() -> ReqFut + Send + Sync + 'static,
        ReqFut: std::future::Future<Output = std::result::Result<Response, reqwest_middleware::Error>> + 'static,
    {
        self.run_and_process(make_request, |resp: Response| {
            async move {
                // Extract the json from the final result.
                let r: std::result::Result<JsonDest, reqwest::Error> = resp.json().await;

                match r {
                    Ok(v) => Ok(v),
                    Err(e) => {
                        #[cfg(not(target_arch = "wasm32"))]
                        let is_connect = e.is_connect();
                        #[cfg(target_arch = "wasm32")]
                        let is_connect = false;

                        if is_connect || e.is_decode() || e.is_body() || e.is_timeout() {
                            // We got an incomplete or corrupted response from the server, possibly due to a dropped
                            // connection.  Presumably this error is transient.
                            Err(RetryableReqwestError::RetryableError(e.into()))
                        } else {
                            Err(RetryableReqwestError::FatalError(e.into()))
                        }
                    },
                }
            }
        })
        .await
    }

    /// Run a connection and process the result as bytes, retrying on transient errors or on issues not getting the
    /// full object.
    ///
    /// The `make_request` function returns a future that resolves to a Result<Response> object as is returned by the
    /// client middleware.  For example, `|| client.clone().get(url).send()` returns a future (as `send()` is async)
    /// that will then be evaluated to get the response.
    ///
    /// This functions acts just like the bytes() function on a client response, but retries the entire connection on
    /// transient errors.
    pub async fn run_and_extract_bytes<ReqFut, ReqFn>(self, make_request: ReqFn) -> Result<Bytes>
    where
        ReqFn: Fn() -> ReqFut + Send + Sync + 'static,
        ReqFut: std::future::Future<Output = std::result::Result<Response, reqwest_middleware::Error>> + 'static,
    {
        self.run_and_process(make_request, |resp: Response| {
            async move {
                // Extract the bytes from the final result.
                let r: std::result::Result<Bytes, reqwest::Error> = resp.bytes().await;

                match r {
                    Ok(v) => Ok(v),
                    Err(e) => {
                        #[cfg(not(target_arch = "wasm32"))]
                        let is_connect = e.is_connect();
                        #[cfg(target_arch = "wasm32")]
                        let is_connect = false;

                        if is_connect || e.is_decode() || e.is_body() || e.is_timeout() {
                            // We got an incomplete or corrupted response from the server, possibly due to a dropped
                            // connection.  Presumably this error is transient.
                            Err(RetryableReqwestError::RetryableError(e.into()))
                        } else {
                            Err(RetryableReqwestError::FatalError(e.into()))
                        }
                    },
                }
            }
        })
        .await
    }

    /// Run a connection and process the result object, retrying on transient errors.
    ///
    /// The `make_request` function returns a future that resolves to a Result<Response> object as is returned by the
    /// client middleware.  For example, `|| client.clone().get(url).send()` returns a future (as `send()` is async)
    /// that will then be evaluated to get the response.
    pub async fn run<ReqFut, ReqFn>(self, make_request: ReqFn) -> Result<Response>
    where
        ReqFn: Fn() -> ReqFut + Send + Sync + 'static,
        ReqFut: std::future::Future<Output = std::result::Result<Response, reqwest_middleware::Error>> + 'static,
    {
        // Just have the process_fn pass through the response.
        self.run_and_process(make_request, |resp| async move { Ok(resp) }).await
    }
}

/// The Retry-After of a 429 or 503 reply, if it has a valid one.
fn retry_after_from_response(resp: &Response) -> Option<Duration> {
    if !matches!(resp.status(), StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE) {
        return None;
    }
    resp.headers().get(reqwest::header::RETRY_AFTER).and_then(parse_retry_after)
}

/// Parses a Retry-After value in delay-seconds.  HTTP-date values are not supported and give `None`, so the retry
/// waits only for the usual backoff, and a 429 holds concurrency increases as it does without a Retry-After.
fn parse_retry_after(value: &reqwest::header::HeaderValue) -> Option<Duration> {
    value.to_str().ok()?.trim().parse::<u64>().ok().map(Duration::from_secs)
}

/// Build pre-jitter retry delays from `base_delay`, raising by `base_delay / 1s` each step.
///
/// `ExponentialBackoff::from_millis(base_delay_ms)` would use `base_delay_ms` as both the
/// first delay and the per-step multiplier (e.g. 3000 -> 3s, 9000s, ...). Instead, the
/// per-step multiplier is derived from `base_delay` in whole seconds and `factor` scales
/// the first delay back to `base_delay`.
fn exponential_retry_delays(
    base_delay: Duration,
    max_attempts: usize,
    max_duration: Duration,
) -> impl Iterator<Item = Duration> {
    let base_delay_ms = base_delay.as_millis().min(u64::MAX as u128) as u64;
    let multiplier = base_delay.as_secs().max(1);
    let factor = (base_delay_ms / multiplier).max(1);
    ExponentialBackoff::from_millis(multiplier)
        .factor(factor)
        .max_delay(max_duration)
        .take(max_attempts)
}

/// Classifies a response status as retryable.
///
/// Equivalent to `reqwest_retry::default_on_request_success`:
/// * 5XX (server error) -> Transient
/// * 408 / 429 -> Transient
/// * Other 4XX -> Fatal
/// * 2XX -> None
/// * Everything else -> Fatal
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retryable {
    Fatal,
    Transient,
}

pub fn default_on_request_success(success: &Response) -> Option<Retryable> {
    let status = success.status();
    if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT || status == StatusCode::TOO_MANY_REQUESTS {
        Some(Retryable::Transient)
    } else if status.is_success() {
        None
    } else {
        Some(Retryable::Fatal)
    }
}

/// Like [request_middleware::default_on_request_failure], but retries all IOErrors instead of a
/// subset. There are a few errors that can occur on certain systems that we will want to retry
/// (e.g. `No buffer space available: (os error 55)`).
///
/// Unfortunately, those errors don't translate to a defined [std::io::ErrorKind], and are thus
/// not able to be effectively filtered.
pub fn on_request_failure(error: &reqwest_middleware::Error) -> Option<Retryable> {
    let reqwest_middleware::Error::Reqwest(error) = error else {
        // If something fails in the middleware we're screwed.
        return Some(Retryable::Fatal);
    };
    // reqwest error
    #[cfg(not(target_arch = "wasm32"))]
    let is_connect = error.is_connect();
    #[cfg(target_arch = "wasm32")]
    let is_connect = false;
    if error.is_timeout() || is_connect {
        Some(Retryable::Transient)
    } else if error.is_body() || error.is_decode() || error.is_builder() || error.is_redirect() {
        Some(Retryable::Fatal)
    } else if error.is_request() {
        // It seems that hyper::Error(IncompleteMessage) is not correctly handled by reqwest.
        // Here we check if the Reqwest error was originated by hyper and map it consistently.
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(hyper_error) = get_source_error_type::<hyper::Error>(&error) {
            // The hyper::Error(IncompleteMessage) is raised if the HTTP response is well formatted but does not
            // contain all the bytes. This can happen when the server has started sending
            // back the response but the connection is cut halfway through. We can safely
            // retry the call, hence marking this error as [`Retryable::Transient`]. Instead
            // hyper::Error(Canceled) is raised when the connection is gracefully closed on
            // the server side.
            let is_io_error = get_source_error_type::<std::io::Error>(hyper_error).is_some();
            if hyper_error.is_incomplete_message() || hyper_error.is_canceled() || is_io_error {
                Some(Retryable::Transient)
            } else {
                Some(Retryable::Fatal)
            }
        } else {
            Some(Retryable::Fatal)
        }
        #[cfg(target_arch = "wasm32")]
        Some(Retryable::Fatal)
    } else {
        // We omit checking if error.is_status() since we check that already.
        // However, if Response::error_for_status is used the status will still
        // remain in the response object.
        None
    }
}

/// Downcasts the given err source into T.
///
/// Note: copied from [request_middleware::get_source_error_type] since that is not
/// publicly exported.
#[cfg(not(target_arch = "wasm32"))]
fn get_source_error_type<T: std::error::Error + 'static>(err: &dyn std::error::Error) -> Option<&T> {
    let mut source = err.source();

    while let Some(err) = source {
        if let Some(err) = err.downcast_ref::<T>() {
            return Some(err);
        }

        source = err.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
    use serde::{Deserialize, Serialize};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockGuard, MockServer, ResponseTemplate};
    use xet_runtime::config::XetConfig;
    use xet_runtime::core::XetContext;

    use super::*;
    use crate::cas_client::adaptive_concurrency::AdaptiveConcurrencyController;

    #[test]
    fn test_exponential_retry_strategy() {
        let base_delay = Duration::from_millis(3000);
        let max_attempts = 5;

        // Old construction: from_millis(base_delay) uses base_delay_ms as both the first
        // delay and the per-step multiplier -> 3s, 9000s, 7500h, ...
        let old_delays: Vec<Duration> =
            ExponentialBackoff::from_millis(base_delay.as_millis().min(u64::MAX as u128) as u64)
                .take(max_attempts)
                .collect();
        assert_eq!(
            old_delays,
            [
                Duration::from_secs(3),
                Duration::from_secs(9000),
                Duration::from_hours(7500),
                Duration::from_hours(22_500_000),
                Duration::from_hours(67_500_000_000),
            ]
        );

        // New construction: multiplier derived from base_delay -> 3s, 9s, 27s, 81s, 243s
        let new_delays: Vec<Duration> = exponential_retry_delays(base_delay, max_attempts, Duration::MAX).collect();
        assert_eq!(
            new_delays,
            [
                Duration::from_secs(3),
                Duration::from_secs(9),
                Duration::from_secs(27),
                Duration::from_secs(81),
                Duration::from_secs(243),
            ]
        );
    }

    #[test]
    fn test_exponential_retry_strategy_caps_at_max_duration() {
        let delays: Vec<Duration> =
            exponential_retry_delays(Duration::from_millis(3000), 5, Duration::from_secs(60)).collect();
        assert_eq!(
            delays,
            [
                Duration::from_millis(3000),
                Duration::from_millis(9000),
                Duration::from_millis(27000),
                Duration::from_secs(60),
                Duration::from_secs(60),
            ]
        );
    }

    fn test_context() -> XetContext {
        let config = XetConfig::new();
        XetContext::from_external(tokio::runtime::Handle::current(), config)
    }

    fn connection_wrapper(api: &'static str) -> RetryWrapper {
        RetryWrapper::new(test_context(), api)
            .with_base_delay(Duration::from_millis(5))
            .with_max_attempts(3)
    }

    fn make_client() -> ClientWithMiddleware {
        ClientBuilder::new(reqwest::Client::new()).build()
    }

    async fn check_success_first_try(server: &MockServer) {
        let _guard = Mock::given(method("GET"))
            .and(path("/success"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let result = connection_wrapper("check_success_first_try")
            .run(move || {
                let url = format!("{}/success", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    async fn check_retry_then_success(server: &MockServer) {
        // First two return 500
        let _guard1 = Mock::given(method("GET"))
            .and(path("/flaky"))
            .respond_with(ResponseTemplate::new(500))
            .up_to_n_times(2)
            .mount_as_scoped(server)
            .await;

        // Third returns 200
        let _guard2 = Mock::given(method("GET"))
            .and(path("/flaky"))
            .respond_with(ResponseTemplate::new(200).set_body_string("Recovered"))
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let result = connection_wrapper("check_retry_then_success")
            .run(move || {
                let url = format!("{}/flaky", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(url).send()
            })
            .await;

        assert!(result.is_ok());
        assert_eq!(&result.unwrap().bytes().await.unwrap()[..], b"Recovered");
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    async fn check_retry_limit_exceeded(server: &MockServer) {
        // Always return 500
        let _guard = Mock::given(method("GET"))
            .and(path("/fail"))
            .respond_with(ResponseTemplate::new(500))
            .expect(4) // 1 initial + 3 retries
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let result = connection_wrapper("check_retry_limit_exceeded")
            .with_max_attempts(3)
            .run(move || {
                let url = format!("{}/fail", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        assert_eq!(counter.load(Ordering::SeqCst), 4);
    }

    async fn check_non_retryable_status(server: &MockServer) {
        // Respond with a 400 Bad Request
        let _guard = Mock::given(method("GET"))
            .and(path("/bad_request"))
            .respond_with(ResponseTemplate::new(400))
            .expect(1)
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let result = connection_wrapper("check_non_retryable_status")
            .run(move || {
                let url = format!("{}/bad_request", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    async fn check_429_retry_if_specified(server: &MockServer) {
        // Respond with a 429 too many requests
        let _guard = Mock::given(method("GET"))
            .and(path("/rate_limit"))
            .respond_with(ResponseTemplate::new(429))
            .expect(4)
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let result = connection_wrapper("check_429_retry_if_specified")
            .with_max_attempts(3)
            .run(move || {
                let url = format!("{}/rate_limit", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        assert_eq!(counter.load(Ordering::SeqCst), 4);
    }

    async fn check_429_no_retry(server: &MockServer) {
        // Respond with a 429 too many requests
        let _guard = Mock::given(method("GET"))
            .and(path("/rate_limit_no_retry"))
            .respond_with(ResponseTemplate::new(429))
            .expect(1)
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let result = connection_wrapper("check_429_no_retry")
            .with_max_attempts(3)
            .with_429_no_retry()
            .run(move || {
                let url = format!("{}/rate_limit_no_retry", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[derive(Serialize, Deserialize, PartialEq, Debug)]
    struct JsonData {
        text: String,
        number: u64,
    }

    async fn check_json_reserialization(server: &MockServer) {
        let data = JsonData {
            text: "test".into(),
            number: 42,
        };

        let _guard = Mock::given(method("GET"))
            .and(path("/json"))
            .respond_with(ResponseTemplate::new(StatusCode::OK).set_body_json(&data))
            .expect(1)
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let ret_data: JsonData = connection_wrapper("check_json_reserialization")
            .run_and_extract_json(move || {
                let url = format!("{}/json", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await
            .unwrap();

        assert_eq!(ret_data, data);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    async fn check_json_unexpected_eof_retry(server: &MockServer) {
        let data = JsonData {
            text: "test".into(),
            number: 42,
        };

        let json_data = serde_json::to_string(&data).unwrap();

        // First response truncated to simulate unexpected EOF
        let _guard1 = Mock::given(method("GET"))
            .and(path("/json_flaky"))
            .respond_with(ResponseTemplate::new(StatusCode::OK).set_body_string(&json_data[..json_data.len() - 5]))
            .up_to_n_times(1)
            .mount_as_scoped(server)
            .await;

        // Second response with full data
        let _guard2 = Mock::given(method("GET"))
            .and(path("/json_flaky"))
            .respond_with(ResponseTemplate::new(StatusCode::OK).set_body_string(&json_data))
            .expect(1)
            .mount_as_scoped(server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let server_uri = server.uri();

        let ret_data: JsonData = connection_wrapper("check_json_unexpected_eof_retry")
            .run_and_extract_json(move || {
                let url = format!("{}/json_flaky", server_uri);
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await
            .unwrap();

        assert_eq!(ret_data, data);
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_retry_wrapper() {
        let server = MockServer::start().await;

        // To avoid "Too many open files" error, we start one server here
        // and then have each check below use the same server with scoped
        // mocks.  When running each of these tests on its own, it seemed
        // we would hit sporadic "Too many open files" errors when the
        // wiremock server was starting.

        check_success_first_try(&server).await;
        check_retry_then_success(&server).await;
        check_retry_limit_exceeded(&server).await;
        check_non_retryable_status(&server).await;
        check_429_retry_if_specified(&server).await;
        check_429_no_retry(&server).await;
        check_json_reserialization(&server).await;
        check_json_unexpected_eof_retry(&server).await;
    }

    #[tokio::test]
    async fn test_404_expected_is_fatal_and_not_retried() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/not_found"))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();

        let result = connection_wrapper("test_404_expected_is_fatal_and_not_retried")
            .with_max_attempts(3)
            .with_expected_404()
            .run(move || {
                let url = format!("{}/not_found", server.uri());
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.status(), Some(StatusCode::NOT_FOUND));
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_412_as_success_returns_response() {
        let server = MockServer::start().await;

        Mock::given(method("PUT"))
            .and(path("/precondition_failed"))
            .respond_with(ResponseTemplate::new(412))
            .expect(1)
            .mount(&server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();

        let result = connection_wrapper("test_412_as_success_returns_response")
            .with_max_attempts(3)
            .with_412_as_success()
            .run(move || {
                let url = format!("{}/precondition_failed", server.uri());
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().put(&url).send()
            })
            .await;

        assert_eq!(result.unwrap().status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_403_no_retry_by_default() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/forbidden"))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();

        let result = connection_wrapper("test_403_no_retry_by_default")
            .with_max_attempts(3)
            .run(move || {
                let url = format!("{}/forbidden", server.uri());
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_400_expected_keeps_concurrency() {
        let server = MockServer::start().await;

        Mock::given(method("PUT"))
            .and(path("/bad_request"))
            .respond_with(ResponseTemplate::new(400))
            .expect(1)
            .mount(&server)
            .await;

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 4));
        // Wait out the testing controller's minimum delay between concurrency decreases.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let permit = controller.acquire_connection_permit().await.unwrap();

        let client = make_client();
        let result = connection_wrapper("test_400_expected_keeps_concurrency")
            .with_expected_400()
            .with_connection_permit(permit, Some(1))
            .run(move || client.clone().put(format!("{}/bad_request", server.uri())).send())
            .await;

        assert_eq!(result.unwrap_err().status(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(controller.total_permits(), 4);
    }

    #[tokio::test]
    async fn test_403_expected_keeps_concurrency() {
        let server = MockServer::start().await;

        Mock::given(method("PUT"))
            .and(path("/forbidden"))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 4));
        // Wait out the testing controller's minimum delay between concurrency decreases.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let permit = controller.acquire_connection_permit().await.unwrap();

        let client = make_client();
        let result = connection_wrapper("test_403_expected_keeps_concurrency")
            .with_expected_403()
            .with_connection_permit(permit, Some(1))
            .run(move || client.clone().put(format!("{}/forbidden", server.uri())).send())
            .await;

        assert_eq!(result.unwrap_err().status(), Some(StatusCode::FORBIDDEN));
        assert_eq!(controller.total_permits(), 4);
    }

    #[tokio::test]
    async fn test_403_retry_when_enabled() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/forbidden"))
            .respond_with(ResponseTemplate::new(403))
            .expect(4)
            .mount(&server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();

        let result = connection_wrapper("test_403_retry_when_enabled")
            .with_max_attempts(3)
            .with_retry_on_403()
            .run(move || {
                let url = format!("{}/forbidden", server.uri());
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_err());
        assert_eq!(counter.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn test_403_retry_then_success() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/forbidden_then_ok"))
            .respond_with(ResponseTemplate::new(403))
            .up_to_n_times(2)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/forbidden_then_ok"))
            .respond_with(ResponseTemplate::new(200).set_body_string("Success"))
            .mount(&server)
            .await;

        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();

        let result = connection_wrapper("test_403_retry_then_success")
            .with_max_attempts(3)
            .with_retry_on_403()
            .run(move || {
                let url = format!("{}/forbidden_then_ok", server.uri());
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;

        assert!(result.is_ok());
        assert_eq!(&result.unwrap().bytes().await.unwrap()[..], b"Success");
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_error_strips_url_query() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let client = make_client();
        let err = connection_wrapper("test_error_strips_url_query")
            .with_max_attempts(1)
            .run(move || client.clone().put(format!("http://{addr}/xorb?X-Amz-Signature=secret")).send())
            .await
            .unwrap_err();

        assert!(!format!("{err} {err:?}").contains("secret"));
    }

    #[tokio::test]
    async fn test_409_retry_then_success() {
        let server = MockServer::start().await;

        Mock::given(method("PUT"))
            .and(path("/conflict_then_ok"))
            .respond_with(ResponseTemplate::new(409))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("PUT"))
            .and(path("/conflict_then_ok"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let client = make_client();
        let result = connection_wrapper("test_409_retry_then_success")
            .with_max_attempts(3)
            .with_retry_on_409()
            .run(move || {
                let url = format!("{}/conflict_then_ok", server.uri());
                client.clone().put(&url).send()
            })
            .await;

        assert_eq!(result.unwrap().status(), StatusCode::OK);
    }

    #[test]
    fn test_parse_retry_after() {
        let parse = |v: &str| parse_retry_after(&reqwest::header::HeaderValue::from_str(v).unwrap());
        assert_eq!(parse("5"), Some(Duration::from_secs(5)));
        assert_eq!(parse(" 5 "), Some(Duration::from_secs(5)));
        assert_eq!(parse("0"), Some(Duration::ZERO));
        assert_eq!(parse("999999"), Some(Duration::from_secs(999999)));
        assert_eq!(parse("18446744073709551615"), Some(Duration::from_secs(u64::MAX)));
        // u64::from_str accepts a leading '+'.  The standard allows only digits, but reading "+5" as 5 s is harmless.
        assert_eq!(parse("+5"), Some(Duration::from_secs(5)));
        assert_eq!(parse(""), None);
        assert_eq!(parse("  "), None);
        assert_eq!(parse("-1"), None);
        assert_eq!(parse("1.5"), None);
        assert_eq!(parse("abc"), None);
        assert_eq!(parse("18446744073709551616"), None);
        assert_eq!(parse("99999999999999999999999"), None);
        assert_eq!(parse("Wed, 21 Oct 2015 07:28:00 GMT"), None);
        let not_text = reqwest::header::HeaderValue::from_bytes(b"5\xff").unwrap();
        assert_eq!(parse_retry_after(&not_text), None);
    }

    /// Runs one GET of `p` through `wrapper`.  Returns the result, the number of requests sent and the time taken.
    async fn timed_get(server: &MockServer, wrapper: RetryWrapper, p: &str) -> (Result<Response>, u32, Duration) {
        let client = make_client();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_ = counter.clone();
        let url = format!("{}{p}", server.uri());
        let start = std::time::Instant::now();
        let result = wrapper
            .run(move || {
                counter_.fetch_add(1, Ordering::Relaxed);
                client.clone().get(&url).send()
            })
            .await;
        (result, counter.load(Ordering::SeqCst), start.elapsed())
    }

    /// Mounts `first` for one request to `p`, then 200 for every later one.
    async fn mount_once_then_ok(server: &MockServer, p: &'static str, first: ResponseTemplate) -> [MockGuard; 2] {
        [
            Mock::given(method("GET"))
                .and(path(p))
                .respond_with(first)
                .up_to_n_times(1)
                .mount_as_scoped(server)
                .await,
            Mock::given(method("GET"))
                .and(path(p))
                .respond_with(ResponseTemplate::new(200))
                .mount_as_scoped(server)
                .await,
        ]
    }

    // The retry delays in these checks are 5 ms, so a wait of a second or more can only come from Retry-After.
    const NO_RETRY_AFTER_WAIT: Duration = Duration::from_millis(900);

    async fn check_retry_after_honored_on(server: &MockServer, status: u16) {
        let p = if status == 429 { "/ra_429" } else { "/ra_503" };
        let _g = mount_once_then_ok(server, p, ResponseTemplate::new(status).insert_header("Retry-After", "1")).await;

        let (result, requests, elapsed) = timed_get(server, connection_wrapper("ra_honored"), p).await;

        assert!(result.is_ok(), "{status}: {result:?}");
        assert_eq!(requests, 2, "{status}");
        assert!(elapsed >= Duration::from_secs(1), "{status}: retried after {elapsed:?}");
    }

    async fn check_retry_after_ignored_on_500(server: &MockServer) {
        let p = "/ra_500";
        let _g = mount_once_then_ok(server, p, ResponseTemplate::new(500).insert_header("Retry-After", "1")).await;

        let (result, requests, elapsed) = timed_get(server, connection_wrapper("ra_500"), p).await;

        assert!(result.is_ok());
        assert_eq!(requests, 2);
        assert!(elapsed < NO_RETRY_AFTER_WAIT, "waited {elapsed:?}");
    }

    async fn check_retry_after_invalid_value_ignored(server: &MockServer) {
        let p = "/ra_invalid";
        let _g = mount_once_then_ok(server, p, ResponseTemplate::new(429).insert_header("Retry-After", "soon")).await;

        let (result, requests, elapsed) = timed_get(server, connection_wrapper("ra_invalid"), p).await;

        assert!(result.is_ok());
        assert_eq!(requests, 2);
        assert!(elapsed < NO_RETRY_AFTER_WAIT, "waited {elapsed:?}");
    }

    async fn check_retry_after_capped_at_max_duration(server: &MockServer) {
        let p = "/ra_capped";
        let _g = mount_once_then_ok(server, p, ResponseTemplate::new(429).insert_header("Retry-After", "999999")).await;

        let wrapper = connection_wrapper("ra_capped").with_max_duration(Duration::from_secs(1));
        let (result, requests, elapsed) = timed_get(server, wrapper, p).await;

        assert!(result.is_ok());
        assert_eq!(requests, 2);
        assert!(elapsed >= Duration::from_secs(1), "retried after {elapsed:?}");
        assert!(elapsed < Duration::from_secs(3), "waited {elapsed:?}, past the 1 s cap");
    }

    async fn check_retry_after_no_wait_after_last_attempt(server: &MockServer) {
        let p = "/ra_exhausted";
        let _g = Mock::given(method("GET"))
            .and(path(p))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "1"))
            .mount_as_scoped(server)
            .await;

        // One retry: one wait between the two attempts, none after the last.
        let wrapper = connection_wrapper("ra_exhausted").with_max_attempts(1);
        let (result, requests, elapsed) = timed_get(server, wrapper, p).await;

        assert!(result.is_err());
        assert_eq!(requests, 2);
        assert!(elapsed >= Duration::from_secs(1), "retried after {elapsed:?}");
        assert!(elapsed < Duration::from_millis(1900), "waited {elapsed:?} after the last attempt");
    }

    async fn check_retry_after_429_no_retry(server: &MockServer) {
        let p = "/ra_no_retry";
        let _g = mount_once_then_ok(server, p, ResponseTemplate::new(429).insert_header("Retry-After", "1")).await;

        let wrapper = connection_wrapper("ra_no_retry").with_429_no_retry();
        let (result, requests, elapsed) = timed_get(server, wrapper, p).await;

        assert!(result.is_err());
        assert_eq!(requests, 1);
        assert!(elapsed < NO_RETRY_AFTER_WAIT, "waited {elapsed:?}");
    }

    #[tokio::test]
    async fn test_retry_after() {
        // One server for all checks; see test_retry_wrapper.
        let server = MockServer::start().await;

        check_retry_after_honored_on(&server, 429).await;
        check_retry_after_honored_on(&server, 503).await;
        check_retry_after_ignored_on_500(&server).await;
        check_retry_after_invalid_value_ignored(&server).await;
        check_retry_after_capped_at_max_duration(&server).await;
        check_retry_after_no_wait_after_last_attempt(&server).await;
        check_retry_after_429_no_retry(&server).await;
    }

    /// A controller that adjusts on every report: no minimum bytes or transfers, a 1 ms window, and
    /// ac_max_healthy_rtt of 500 ms, well under a 1 s Retry-After.
    fn eager_controller() -> (XetContext, Arc<AdaptiveConcurrencyController>) {
        let mut config = XetConfig::new();
        config.client.ac_max_healthy_rtt = Duration::from_millis(500);
        config.client.ac_min_adjustment_window_ms = 1;
        let ctx = XetContext::from_external(tokio::runtime::Handle::current(), config);
        let controller = AdaptiveConcurrencyController::new(ctx.clone(), "eager", 8, (1, 16), 0, 0);
        (ctx, controller)
    }

    /// Runs one GET of `p` with a permit from `controller`, with waits capped at 1 s (retry_max_duration); returns
    /// the result and the time taken.
    async fn get_with_permit(
        server: &MockServer,
        ctx: XetContext,
        controller: &Arc<AdaptiveConcurrencyController>,
        p: &str,
    ) -> (Result<Response>, Duration) {
        let permit = controller.acquire_connection_permit().await.unwrap();
        // Let the controller's adjustment window pass.
        tokio::time::sleep(Duration::from_millis(10)).await;

        let client = make_client();
        let url = format!("{}{p}", server.uri());
        let start = std::time::Instant::now();
        let result = RetryWrapper::new(ctx, "permit")
            .with_base_delay(Duration::from_millis(5))
            .with_max_attempts(3)
            .with_max_duration(Duration::from_secs(1))
            .with_connection_permit(permit, Some(1))
            .run(move || client.clone().get(&url).send())
            .await;
        (result, start.elapsed())
    }

    /// A 429 with Retry-After starts the controller's increase hold and decreases concurrency once.  The wait happens
    /// before the retried transfer starts, so it does not count in that transfer's RTT: if it did, the retried
    /// transfer would exceed ac_max_healthy_rtt and decrease concurrency a second time.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_retry_after_429_holds_increases_and_is_not_counted_in_rtt() {
        let server = MockServer::start().await;
        let p = "/ra_permit_429";
        let _g = mount_once_then_ok(&server, p, ResponseTemplate::new(429).insert_header("Retry-After", "1")).await;
        let (ctx, controller) = eager_controller();

        let (result, elapsed) = get_with_permit(&server, ctx, &controller, p).await;

        assert!(result.is_ok());
        assert!(elapsed >= Duration::from_secs(1), "retried after {elapsed:?}");
        assert!(logs_contain("rate limited (HTTP 429, Retry-After = 1s)"));
        assert_eq!(controller.total_permits(), 7);
        assert!(!logs_contain("exceeded max healthy RTT"));
    }

    /// A 429 without Retry-After also starts the hold.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_429_without_retry_after_holds_increases() {
        let server = MockServer::start().await;
        let p = "/ra_permit_429_none";
        let _g = mount_once_then_ok(&server, p, ResponseTemplate::new(429)).await;
        let (ctx, controller) = eager_controller();

        let (result, _) = get_with_permit(&server, ctx, &controller, p).await;

        assert!(result.is_ok());
        assert!(logs_contain("rate limited (HTTP 429, Retry-After = none)"));
        assert_eq!(controller.total_permits(), 7);
    }

    /// A 503 with Retry-After delays the retry but is an ordinary failure for the controller: no hold.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_503_with_retry_after_does_not_hold_increases() {
        let server = MockServer::start().await;
        let p = "/ra_permit_503";
        let _g = mount_once_then_ok(&server, p, ResponseTemplate::new(503).insert_header("Retry-After", "1")).await;
        let (ctx, controller) = eager_controller();

        let (result, elapsed) = get_with_permit(&server, ctx, &controller, p).await;

        assert!(result.is_ok());
        assert!(elapsed >= Duration::from_secs(1), "retried after {elapsed:?}");
        assert!(!logs_contain("rate limited"));
        assert_eq!(controller.total_permits(), 7);
    }

    /// A Retry-After too large to add to an Instant is capped at retry_max_duration where it is read, so the
    /// controller's hold sees the same bounded value as the retry wait.  Uncapped, computing the hold's deadline
    /// panicked with "overflow when adding duration to instant".
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_huge_retry_after_is_capped_before_the_hold() {
        let server = MockServer::start().await;
        let p = "/ra_permit_huge";
        let huge = ResponseTemplate::new(429).insert_header("Retry-After", "18446744073709551615");
        let _g = mount_once_then_ok(&server, p, huge).await;
        let (ctx, controller) = eager_controller();

        let (result, elapsed) = get_with_permit(&server, ctx, &controller, p).await;

        assert!(result.is_ok());
        assert!(elapsed >= Duration::from_secs(1), "retried after {elapsed:?}");
        assert!(elapsed < Duration::from_secs(3), "waited {elapsed:?}, past the 1 s cap");
        assert!(logs_contain("rate limited (HTTP 429, Retry-After = 1s)"));
    }
}
