use std::time::Duration;

use crate::utils::ByteSize;

crate::config::macros::xet_config_group!(client, {

    /// Retry at most this many times before permanently failing.
    ///
    /// The default value is 5.
    ///
    /// Use the environment variable `HF_XET_CLIENT_RETRY_MAX_ATTEMPTS` to set this value.
    ref retry_max_attempts : usize = 5;

    /// On errors that can be retried, delay for this amount of time
    /// before retrying.
    ///
    /// The default value is 3sec.
    ///
    /// Use the environment variable `HF_XET_CLIENT_RETRY_BASE_DELAY` to set this value.
    ref retry_base_delay : Duration = Duration::from_millis(3000);

    /// Cap each individual retry sleep at this duration.
    ///
    /// Applied as the per-attempt maximum backoff delay. Retries continue until
    /// `retry_max_attempts` is exhausted; the total time spent sleeping across
    /// retries may exceed this value.
    ///
    /// The default value is 6min.
    ///
    /// Use the environment variable `HF_XET_CLIENT_RETRY_MAX_DURATION` to set this value.
    ref retry_max_duration: Duration = Duration::from_secs(6 * 60);

    /// Cleanup idle connections that are unused for this amount of time.
    ///
    /// The default value is 60sec.
    ///
    /// Use the environment variable `HF_XET_CLIENT_IDLE_CONNECTION_TIMEOUT` to set this value.
    ref idle_connection_timeout: Duration = Duration::from_secs(60);

    /// Only no more than this number of idle connections in the connection pool.
    ///
    /// The default value is 16.
    ///
    /// Use the environment variable `HF_XET_CLIENT_MAX_IDLE_CONNECTIONS` to set this value.
    ref max_idle_connections: usize = 16;

    /// Maximum time allowed to establish a TCP connection to the server.
    /// This timeout applies only to connection establishment, not to data transfer.
    ///
    /// The default value is 60 seconds.
    ///
    /// Use the environment variable `HF_XET_CLIENT_CONNECT_TIMEOUT` to set this value.
    ref connect_timeout: Duration = Duration::from_secs(60);

    /// Maximum time allowed between receiving data packets during a transfer.
    /// This timeout resets whenever data is received, allowing slow but progressing
    /// transfers to complete. If no data is received for this duration, the connection
    /// is considered stalled and will timeout.
    ///
    /// The default value is 300 seconds.
    ///
    /// Use the environment variable `HF_XET_CLIENT_READ_TIMEOUT` to set this value.
    ref read_timeout: Duration = Duration::from_secs(300);

    /// Evaluation window for detecting stalled or trickling download streams.
    /// If a range download transfers fewer bytes than the minimum speed threshold
    /// over this window, the stream is aborted and retried on a fresh connection.
    /// Set to 0 to disable stall detection.
    ///
    /// The default value is 15 seconds.
    ///
    /// Use the environment variable `HF_XET_CLIENT_DOWNLOAD_STALL_WINDOW` to set this value.
    ref download_stall_window: Duration = Duration::from_secs(15);

    /// Absolute minimum throughput (in bytes/sec) for a download stream before it is
    /// considered stalled and retried on a fresh connection.
    ///
    /// The default value is 32kb.
    ///
    /// Use the environment variable `HF_XET_CLIENT_DOWNLOAD_MIN_SPEED` to set this value.
    ref download_min_speed: ByteSize = ByteSize::from("32kb");

    /// Minimum fraction of the estimated per-connection fair-share bandwidth below which
    /// a download stream is considered a straggler and retried on a fresh connection.
    /// Set to 0.0 to use only `download_min_speed`.
    ///
    /// The default value is 0.15.
    ///
    /// Use the environment variable `HF_XET_CLIENT_DOWNLOAD_MIN_SPEED_RATIO` to set this value.
    ref download_min_speed_ratio: f64 = 0.15;

    /// Send a report of a successful partial upload every 512kb.
    ///
    /// The default value is 524288.
    ///
    /// Use the environment variable `HF_XET_CLIENT_UPLOAD_REPORTING_BLOCK_SIZE` to set this value.
    ref upload_reporting_block_size : usize = 512 * 1024;

    /// Whether or not to enable the adaptive concurrency control.
    ///
    /// The default value is true.
    ///
    /// Use the environment variable `HF_XET_CLIENT_ENABLE_ADAPTIVE_CONCURRENCY` to set this value.
    ref enable_adaptive_concurrency: bool = true;

    /// Upload xorbs through the xorb upload API (`/v1/xorbs`) instead of requesting upload grants.
    ///
    /// The default value is false.
    ///
    /// Use the environment variable `HF_XET_CLIENT_LEGACY_DIRECT_XORB_UPLOAD` to set this value.
    ref legacy_direct_xorb_upload: bool = false;

    /// Upload grants requested for one xorb before uploading it through the xorb upload API instead. A new grant is
    /// requested when a commit finds no uploaded data or the grant URL rejects the upload. Values below 1 count as 1.
    ///
    /// The default value is 3.
    ///
    /// Use the environment variable `HF_XET_CLIENT_MAX_XORB_GRANT_ATTEMPTS` to set this value.
    ref max_xorb_grant_attempts: usize = 3;

    /// The minimum time in milliseconds between adjustments when increasing the concurrency.
    ///
    /// The default value is 500ms.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MIN_ADJUSTMENT_WINDOW_MS` to set this value.
    ref ac_min_adjustment_window_ms: u64 = 500;

    /// The minimum number of bytes that must be observed before we start adjusting the concurrency.  This,
    /// along with ac_num_transmissions_required_for_adjustment, ensure that we have enough data points to
    /// accurately predict the RTT.  When these are too low, we observe that we can scale up the concurrency too quickly,
    /// causing a burst of failed connections at the start of a transfer.
    ///
    /// The default value is 20mb.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MIN_BYTES_REQUIRED_FOR_ADJUSTMENT` to set this value.
    ref ac_min_bytes_required_for_adjustment: ByteSize = ByteSize::from("20mb");

    /// The minimum number of completed transmissions that must be observed before we start adjusting the concurrency.
    /// This ensures we have enough data points to make reliable adjustments.
    ///
    /// The default value is 1, meaning we start adjusting the concurrency as soon as we have a completed transmission.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_NUM_TRANSMISSIONS_REQUIRED_FOR_ADJUSTMENT` to set this value.
    ref ac_num_transmissions_required_for_adjustment: u64 = 1;

    /// Observations of observed transfer time and deviances are tracked using exponentially
    /// weighted decay. This is parameterized by the half life in number of samples.
    /// Thus if this value is 100, it means that observations count for 50% weight after 100 samples, 25% weight
    /// after 200 samples, etc. This allows us adapt to changing network conditions and give more
    /// weight to newer observations, but still maintain history.
    ///
    /// There are two things being tracked in this model; a prediction of the latency and a record of
    /// how accurate the model is.
    ///
    /// The default value is 64.0.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_LATENCY_RTT_HALF_LIFE` to set this value.
    ref ac_latency_rtt_half_life: f64 = 64.0;

    /// Observations of deviance (the ratio of actual vs predicted latency) are tracked using
    /// exponentially weighted decay. This is parameterized by the half life in number of samples.
    /// Thus if this value is 8, it means that observations count for 50% weight after 8 samples, 25% weight
    /// after 16 samples, etc. This allows us adapt to changing network conditions more quickly and give more
    /// weight to newer observations, but still maintain history.
    ///
    /// The default value is 8.0.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_SUCCESS_TRACKING_HALF_LIFE` to set this value.
    ref ac_success_tracking_half_life: f64 = 8.0;

    /// The target RTT (in seconds) for increasing concurrency.
    /// Concurrency is only increased if the predicted RTT is below this target.
    ///
    /// The default value is 60 seconds.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_TARGET_RTT` to set this value.
    ref ac_target_rtt: Duration = Duration::from_secs(60);

    /// The maximum acceptable RTT (in seconds) for a transfer to be considered successful.
    /// Transfers taking longer than this are counted as failures.
    ///
    /// The default value is 90 seconds.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MAX_HEALTHY_RTT` to set this value.
    ref ac_max_healthy_rtt: Duration = Duration::from_secs(90);

    /// The RTT cutoff quantile used to determine success vs failure.
    /// A transmission is considered a success if it completes within a healthy time and
    /// it's within a reasonable margin of error from the predicted rtt for a packet of
    /// its size. If the rtt actual value is much higher than the predicted rtt, than it can
    /// indicate unacceptable congestion. Thus in this case, we count values where the actual
    /// is much higher than the predicted rtt to be a failure, even if they do succeed within a
    /// healthy total RTT value.
    ///
    /// The default value is 0.95.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_RTT_SUCCESS_MAX_QUANTILE` to set this value.
    ref ac_rtt_success_max_quantile: f64 = 0.95;

    /// The success ratio threshold above which we increase concurrency.
    /// When the tracked success ratio exceeds this value, it indicates the connection
    /// is performing well and can handle more concurrency, provided the RTT is predicted to
    /// be below the target RTT.
    ///
    /// The default value is 0.8.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_HEALTHY_SUCCESS_RATIO_THRESHOLD` to set this value.
    ref ac_healthy_success_ratio_threshold: f64 = 0.8;

    /// The success ratio threshold below which we decrease concurrency.
    /// When the tracked success ratio falls below this value, it indicates the connection
    /// is struggling and concurrency should be reduced.
    ///
    /// The default value is 0.5.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_UNHEALTHY_SUCCESS_RATIO_THRESHOLD` to set this value.
    ref ac_unhealthy_success_ratio_threshold: f64 = 0.5;

    /// The maximum reference transmission size used for bandwidth target checks.
    /// The dynamic reference size (estimated from observed transfer sizes) is capped at this value.
    ///
    /// The default value is 64MB.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MAX_REFERENCE_TRANSMISSION_SIZE` to set this value.
    ref ac_max_reference_transmission_size: ByteSize = ByteSize::from("64mb");

    /// The minimum reference transmission size used for bandwidth target checks.
    /// The dynamic reference size (estimated from observed transfer sizes) is floored at this value
    /// to prevent excessively aggressive concurrency increases with very small transfers.
    ///
    /// The default value is 1MB.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MIN_REFERENCE_TRANSMISSION_SIZE` to set this value.
    ref ac_min_reference_transmission_size: ByteSize = ByteSize::from("1mb");

    /// Log the concurrency on this interval.
    ///
    /// The default value is 10 seconds.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_LOGGING_INTERVAL_MS` to set this value.
    ref ac_logging_interval_ms: u64 = 10 * 1000;

    /// The maximum number of simultaneous xorb and/or shard upload streams permitted by
    /// the adaptive concurrency control.
    ///
    /// The default value is 64.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MAX_UPLOAD_CONCURRENCY` to set this value.
    ref ac_max_upload_concurrency: usize = 64;

    /// The minimum number of simultaneous xorb and/or shard upload streams that the
    /// adaptive concurrency control may reduce the concurrency down to on slower connections.
    ///
    /// The default value is 2.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MIN_UPLOAD_CONCURRENCY` to set this value.
    ref ac_min_upload_concurrency: usize = 1;

    /// The starting number of concurrent upload streams, which will increase up to max_concurrent_uploads
    /// on successful completions.
    ///
    /// The default value is 2.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_INITIAL_UPLOAD_CONCURRENCY` to set this value.
    ref ac_initial_upload_concurrency: usize = 2;

    /// The maximum number of simultaneous download streams permitted by
    /// the adaptive concurrency control.
    ///
    /// The default value is 64.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MAX_DOWNLOAD_CONCURRENCY` to set this value.
    ref ac_max_download_concurrency: usize = 64;

    /// The minimum number of simultaneous download streams that the
    /// adaptive concurrency control may reduce the concurrency down to on slower connections.
    ///
    /// The default value is 1.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_MIN_DOWNLOAD_CONCURRENCY` to set this value.
    ref ac_min_download_concurrency: usize = 1;

    /// The starting number of concurrent download streams, which will increase up to max_concurrent_downloads
    /// on successful completions.
    ///
    /// The default value is 4.
    ///
    /// Use the environment variable `HF_XET_CLIENT_AC_INITIAL_DOWNLOAD_CONCURRENCY` to set this value.
    ref ac_initial_download_concurrency: usize = 4;

    /// Path to Unix domain socket for CAS HTTP connections.
    /// When set, all CAS HTTP traffic uses this socket instead of TCP.
    /// Only supported on Linux/macOS (not WASM).
    ///
    /// The default value is None (use TCP).
    ///
    /// Use the environment variable `HF_XET_CLIENT_UNIX_SOCKET_PATH` to set this value.
    ref unix_socket_path: Option<String> = None;

    /// The reconstruction API version to request from the CAS server.
    /// When set to 1 or 2, forces that version with no fallback.
    /// When unset, auto-detects by trying V2 first, falling back to V1 on 404 or 501.
    ///
    /// The default value is None (auto-detect).
    ///
    /// Use the environment variable `HF_XET_CLIENT_RECONSTRUCTION_API_VERSION` to set this value.
    ref reconstruction_api_version: Option<u32> = None;

    /// The shard upload API version to request from the CAS server.
    /// When set to 1 or 2, forces that version with no fallback.
    /// When unset, auto-detects by trying V2 first, falling back to V1 on 404 or 501.
    ///
    /// The default value is None (auto-detect).
    ///
    /// Use the environment variable `HF_XET_CLIENT_SHARD_API_VERSION` to set this value.
    ref shard_api_version: Option<u32> = None;

    /// Whether to use multi-range HTTP requests when fetching xorb data.
    /// When false (default), V2 multi-range fetch entries are split into
    /// individual single-range requests executed in parallel, which avoids
    /// slow server-side multirange processing.
    /// When true, multi-range requests are sent as-is.
    ///
    /// The default value is false.
    ///
    /// Use the environment variable `HF_XET_CLIENT_ENABLE_MULTIRANGE_FETCHING` to set this value.
    ref enable_multirange_fetching: bool = false;

});
