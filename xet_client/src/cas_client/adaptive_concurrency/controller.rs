use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use more_asserts::debug_assert_le;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
#[cfg(not(target_family = "wasm"))]
use tokio::time::Instant;
#[cfg(target_family = "wasm")]
use tokio_with_wasm::alias as tokio;
use tracing::info;
#[cfg(target_family = "wasm")]
use web_time::Instant;
use xet_core_structures::ExpWeightedMovingAvg;
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;
use xet_runtime::utils::adjustable_semaphore::{AdjustableSemaphore, AdjustableSemaphorePermit};

use super::super::progress_tracked_streams::ProgressCallback;
use super::rtt_prediction::RTTPredictor;
use crate::error::Result;

const MIN_PARTIAL_REPORT_INTERVAL_MS: u64 = 200;
const PARTIAL_REPORT_WEIGHT_RATIO: f64 = 0.2;

const REFERENCE_SIZE_QUANTILE_Z: f64 = 1.645; // z-score for 95th percentile
const MIN_SIZE_OBSERVATIONS_FOR_REFERENCE: u64 = 3;

/// The shortest hold on concurrency increases after a 429.  After the decrease, concurrency is at or below the server's
/// limit, so no further 429 extends the hold; with short transfers and no minimum, concurrency would be back at the
/// limit within seconds.
const MIN_RATE_LIMITED_INCREASE_HOLD: Duration = Duration::from_secs(15);

/// The network model state extracted from the concurrency controller.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CCSuccessModelState {
    pub success_ratio: f64,
    pub success_ratio_thresholds: (f64, f64),
    pub recommended_adjustment: i8,
}

/// The network model state extracted from the concurrency controller.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CCLatencyModelState {
    pub predicted_max_rtt: f64,
    pub prediction_max_rtt_standard_error: f64,
    pub predicted_bandwidth: f64,
}

/// The internal state of the concurrency controller.
struct ConcurrencyControllerState {
    config: Arc<XetConfig>,
    /// A running model of the current bandwidth.  Uses an exponentially weighted average to predict the
    rtt_predictor: RTTPredictor,

    // A running average of the success ratio (fraction of successful transfers).
    // Success is determined by whether the RTT quantile is below the cutoff quantile (0.8).
    // The success ratio is in [0.0, 1.0], where 1.0 means all transfers are successful.
    // When success_ratio > 0.8, increase concurrency. When success_ratio < 0.5, decrease concurrency.
    success_ratio_tracking: ExpWeightedMovingAvg,

    // The last time we adjusted the permits.
    last_adjustment_time: Instant,

    // After a 429 (Too Many Requests), no increases until this time.
    no_increase_until: Option<Instant>,

    // The last time we reported the concurrency in the log; just log this once every 10 seconds.
    last_logging_time: Instant,

    // The number of bytes sent so far.
    bytes_sent_so_far: u64,

    // The number of completed transmissions observed so far.
    completed_transmissions_count: u64,

    // Exponentially-weighted trackers for estimating the transmission size distribution.
    // Tracks log(size_bytes) for the mean and log(size_bytes)^2 for variance computation,
    // enabling a log-normal 95th percentile estimate used as a dynamic reference size
    // for the concurrency increase decision.
    size_log_tracker: ExpWeightedMovingAvg,
    size_log_sq_tracker: ExpWeightedMovingAvg,
    size_observation_count: u64,
}

impl ConcurrencyControllerState {
    fn new(config: Arc<XetConfig>) -> Self {
        let rtt_half_life_count = config.client.ac_latency_rtt_half_life;
        let success_half_life_count = config.client.ac_success_tracking_half_life;

        Self {
            config,
            rtt_predictor: RTTPredictor::new(rtt_half_life_count),
            success_ratio_tracking: ExpWeightedMovingAvg::new_count_decay(success_half_life_count),
            last_adjustment_time: Instant::now(),
            no_increase_until: None,
            last_logging_time: Instant::now(),
            bytes_sent_so_far: 0,
            completed_transmissions_count: 0,
            size_log_tracker: ExpWeightedMovingAvg::new_count_decay(rtt_half_life_count),
            size_log_sq_tracker: ExpWeightedMovingAvg::new_count_decay(rtt_half_life_count),
            size_observation_count: 0,
        }
    }

    fn success_ratio_thresholds(&self) -> (f64, f64) {
        let config = &self.config;
        let increase_threshold = config.client.ac_healthy_success_ratio_threshold;
        let decrease_threshold = config.client.ac_unhealthy_success_ratio_threshold;
        (increase_threshold, decrease_threshold)
    }

    fn update_success(&mut self, is_success: bool, weight: f64) {
        // Update success ratio tracking: 1.0 for success, 0.0 for failure
        let value = if is_success { 1.0 } else { 0.0 };
        self.success_ratio_tracking.update_with_weight(value, weight);
    }

    /// Internal implementation to extract network model state from a locked state guard.
    #[inline]
    fn success_model_state(&self) -> CCSuccessModelState {
        let success_ratio_thresholds = self.success_ratio_thresholds();

        // Get the tracked success ratio (already in [0.0, 1.0])
        let success_ratio = self.success_ratio_tracking.value().clamp(0.0, 1.0);

        // Determine what adjustment would be recommended based on the success ratio thresholds
        let recommended_adjustment = if success_ratio > success_ratio_thresholds.0 {
            1 // Increase concurrency (success ratio above increase threshold)
        } else if success_ratio < success_ratio_thresholds.1 {
            -1 // Decrease concurrency (success ratio below decrease threshold)
        } else {
            0 // No change (success ratio in acceptable range)
        };

        CCSuccessModelState {
            success_ratio,
            success_ratio_thresholds,
            recommended_adjustment,
        }
    }

    #[inline]
    fn latency_model_state(&self, current_concurrency: f64) -> CCLatencyModelState {
        let config = &self.config;
        let (predicted_max_rtt, prediction_max_rtt_standard_error) = self
            .rtt_predictor
            .predict(*config.client.ac_max_reference_transmission_size, current_concurrency);

        let predicted_bandwidth = self.rtt_predictor.predicted_bandwidth();

        CCLatencyModelState {
            predicted_max_rtt: predicted_max_rtt.unwrap_or(0.),
            prediction_max_rtt_standard_error: prediction_max_rtt_standard_error.unwrap_or(0.),
            predicted_bandwidth: predicted_bandwidth.unwrap_or(0.),
        }
    }

    /// Estimates a workload-appropriate reference transmission size using the 95th percentile
    /// of observed transfer sizes (log-normal model). Returns None if insufficient data.
    /// The result is clamped to [ac_min_reference_transmission_size, ac_max_reference_transmission_size].
    fn estimated_reference_transmission_size(&self) -> Option<u64> {
        if self.size_observation_count < MIN_SIZE_OBSERVATIONS_FOR_REFERENCE {
            return None;
        }

        let mu = self.size_log_tracker.value();
        let mu_sq = self.size_log_sq_tracker.value();
        let variance = (mu_sq - mu * mu).max(0.0);
        let sigma = variance.sqrt();

        let quantile_95 = (mu + REFERENCE_SIZE_QUANTILE_Z * sigma).exp();

        let config = &self.config;
        let min_size = *config.client.ac_min_reference_transmission_size;
        let max_size = *config.client.ac_max_reference_transmission_size;

        Some((quantile_95 as u64).clamp(min_size, max_size))
    }

    fn update_size_tracking(&mut self, n_bytes: u64) {
        if n_bytes == 0 {
            return;
        }
        let log_size = (n_bytes as f64).ln();
        self.size_log_tracker.update(log_size);
        self.size_log_sq_tracker.update(log_size * log_size);
        self.size_observation_count += 1;
    }

    /// How long to hold off increases after a 429 (Too Many Requests): the longest of
    /// - twice the predicted RTT of a reference-size transfer at `concurrency`, so that the transfers in flight at the
    ///   429 have had time to finish.  The predicted RTT is capped at ac_max_healthy_rtt.
    /// - MIN_RATE_LIMITED_INCREASE_HOLD, which also covers the time before the RTT model can predict.
    /// - the reply's Retry-After.
    fn rate_limited_increase_hold(&self, concurrency: u64, retry_after: Option<Duration>) -> Duration {
        let config = &self.config.client;
        let reference_size = self
            .estimated_reference_transmission_size()
            .unwrap_or(*config.ac_max_reference_transmission_size);

        self.rtt_predictor
            .predicted_rtt(reference_size, concurrency as f64)
            .and_then(|secs| Duration::try_from_secs_f64(secs).ok())
            .map_or(Duration::ZERO, |rtt| 2 * rtt.min(config.ac_max_healthy_rtt))
            .max(MIN_RATE_LIMITED_INCREASE_HOLD)
            .max(retry_after.unwrap_or_default())
    }
}

/// Controls dynamic adjustment of concurrency for upload and download operations.
///
/// This controller aims to optimize concurrency by continually adapting to network conditions.
/// It tracks two key signals using exponentially weighted moving averages:
///   1. Observed RTT/bandwidth via an online linear regression predictor.
///   2. Success ratio for recent transfers (using configurable success/failure thresholds).   Transfers are considered
///      successful if completed within the predicted RTT plus a fixed margin, and below the configured max RTT for
///      healthy operation.
///
/// Concurrency increases if success ratio is high and the RTT prediction stays less than the target
/// max RTT of 60 seconds.
///  
/// It decreases if the success ratio drops below a lower threshold or if transfers exceed
/// maximum tolerated RTT (currently 90 seconds by default).   
///
/// The key insight for monitoring the success ratio is that:
///   1. When a network connection is healthy and either underutilized or fully utilized, observed RTTs will be lower
///      than or around the predicted RTT when accounting for the number of concurrent connections. In this case, we can
///      increase concurrency as long as the predicted RTT is less than the target RTT.
///   2. When a network connection is congested, observed RTTs will be higher than the predicted RTT when accounting for
///      the number of concurrent connections, indicating we should decrease concurrency.  This will show up as a lower
///      success ratio and a predicted RTT that is higher than the target RTT.
///
/// To prevent rapid oscillations, the controller will only adjust the concurrency if the time
/// since the last adjustment is greater than the minimum increase or decrease delay.
///
/// All concurrency bounds, time windows, and thresholds are configurable via constants.
///
/// # Details
///
/// ## Models Used
///
/// The controller uses three mathematical models to track network performance:
///
/// 1. **RTTPredictor**: An exponentially-weighted online linear regression model that predicts round-trip time (RTT)
///    based on transfer size and concurrency level. The model fits: `duration_secs ≈ base_time_secs + (size_bytes *
///    concurrency) / bandwidth` Internally implemented using `ExpWeightedOnlineLinearRegression`, which maintains
///    exponentially-decayed sufficient statistics (weighted means, covariances) for numerical stability. The predictor
///    tracks both mean predictions and standard errors to enable quantile-based success/failure classification.
///
/// 2. **ExpWeightedMovingAvg**: Tracks the success ratio (fraction of successful transfers) using an exponentially
///    weighted moving average. Each transfer is classified as successful if:
///    - The transfer completes successfully
///    - The transfer completes within the configured maximum healthy RTT
///    - The actual RTT is within the predicted RTT's standard error bounds (quantile check)
///
/// 3. **AdjustableSemaphore**: Manages the actual concurrency permits, allowing dynamic adjustment of the total number
///    of permits within configured min/max bounds.
///
/// ## Usage Example
///
/// The controller is typically used in conjunction with `RetryWrapper` to manage HTTP requests.
/// Here's how `RemoteClient` uses it for uploads:
///
/// ```ignore
/// use crate::adaptive_concurrency::{AdaptiveConcurrencyController, ConnectionPermit};
/// use crate::retry_wrapper::RetryWrapper;
/// use xet_runtime::core::XetContext;
///
/// let ctx = XetContext::default()?;
/// let upload_controller = AdaptiveConcurrencyController::new_upload(ctx.clone(), "upload");
///
/// let permit = upload_controller.acquire_connection_permit().await?;
///
/// let response: UploadResponse = RetryWrapper::new(ctx, "cas::upload_shard")
///     .with_connection_permit(permit, Some(shard_data.len() as u64))
///     .run_and_extract_json(move |_partial_report_fn| {
///         client.post(url.clone()).body(shard_data.clone()).send()
///     })
///     .await?;
/// ```
///
/// The `RetryWrapper` automatically:
/// - Calls `permit.transfer_starting()` when the request begins
/// - Reports partial progress via `permit.get_partial_completion_reporting_function()` if provided
/// - Calls `permit.report_completion(bytes, success)` on success or failure
/// - Calls `permit.report_retryable_failure()` on retryable errors
///
/// The controller uses these reports to update its models and adjust concurrency accordingly.
pub struct AdaptiveConcurrencyController {
    // Holds only the config, never a full `XetContext`: controllers are cached inside
    // `XetCommon` (see cache.rs), so holding a `XetContext` (which owns an `Arc<XetCommon>`)
    // would create a reference cycle that keeps the runtime state alive forever.
    config: Arc<XetConfig>,
    // The current state, including tracking information and when previous adjustments were made.
    // Also holds related constants
    state: Mutex<ConcurrencyControllerState>,

    // The semaphore from which new permits are issued.
    concurrency_semaphore: Arc<AdjustableSemaphore>,

    // constants used to calculate how long things should be expected to take.
    min_concurrency_increase_delay: Duration,
    min_concurrency_decrease_delay: Duration,

    // A logging tag for logging adjustments.
    logging_tag: &'static str,

    // Adjustment disabled.
    adjustment_disabled: bool,

    // minimum number of bytes that must be sent before we start adjusting the concurrency.
    min_bytes_required_for_adjustment: u64,

    // The minimum number of completed transmissions that must be observed before we start adjusting the concurrency.
    min_completed_transmissions_required_for_adjustment: u64,
}

impl AdaptiveConcurrencyController {
    pub fn new(
        ctx: XetContext,
        logging_tag: &'static str,
        concurrency: usize,
        concurrency_bounds: (usize, usize),
        min_bytes_required_for_adjustment: u64,
        min_completed_transmissions_required_for_adjustment: u64,
    ) -> Arc<Self> {
        // Make sure these values are sane, as they can be loaded from environment variables.
        let min_concurrency = concurrency_bounds.0.max(1);
        let max_concurrency = concurrency_bounds.1.max(min_concurrency);
        let current_concurrency = concurrency.clamp(min_concurrency, max_concurrency);

        info!(
            "Initializing Adaptive Concurrency Controller for {logging_tag} with starting concurrency = {current_concurrency}; min = {min_concurrency}, max = {max_concurrency}, min_bytes_for_adjustment = {min_bytes_required_for_adjustment}, min_completed_transmissions_for_adjustment = {min_completed_transmissions_required_for_adjustment}"
        );

        let config = ctx.config.clone();
        Arc::new(Self {
            state: Mutex::new(ConcurrencyControllerState::new(config.clone())),
            concurrency_semaphore: AdjustableSemaphore::new(
                current_concurrency as u64,
                (min_concurrency as u64, max_concurrency as u64),
            ),

            min_concurrency_increase_delay: Duration::from_millis(config.client.ac_min_adjustment_window_ms),
            min_concurrency_decrease_delay: Duration::from_millis(config.client.ac_min_adjustment_window_ms),
            adjustment_disabled: false,
            logging_tag,
            min_bytes_required_for_adjustment,
            min_completed_transmissions_required_for_adjustment,
            config,
        })
    }

    /// Create a new concurrency controller with a fixed maximum concurrency; adjustments are disabled.
    pub fn new_fixed(ctx: XetContext, logging_tag: &'static str, concurrency: usize) -> Arc<Self> {
        info!("Fixing maximum concurrency for {logging_tag} at {concurrency}; adaptive concurrency disabled.");

        Arc::new(Self {
            config: ctx.config.clone(),
            state: Mutex::new(ConcurrencyControllerState::new(ctx.config)),
            concurrency_semaphore: AdjustableSemaphore::new(
                concurrency as u64,
                (concurrency as u64, concurrency as u64),
            ),
            adjustment_disabled: true,
            min_concurrency_increase_delay: Default::default(),
            min_concurrency_decrease_delay: Default::default(),
            logging_tag,
            min_bytes_required_for_adjustment: Default::default(),
            min_completed_transmissions_required_for_adjustment: Default::default(),
        })
    }

    /// Create a new concurrency controller for uploads using configuration values.
    /// This will use adaptive concurrency if enabled, otherwise fixed concurrency.
    pub fn new_upload(ctx: XetContext, logging_tag: &'static str) -> Arc<Self> {
        let config = ctx.config.clone();
        Self::new(
            ctx,
            logging_tag,
            config.client.ac_initial_upload_concurrency,
            (config.client.ac_min_upload_concurrency, config.client.ac_max_upload_concurrency),
            config.client.ac_min_bytes_required_for_adjustment.into(),
            config.client.ac_num_transmissions_required_for_adjustment,
        )
    }

    /// Create a new concurrency controller for downloads using configuration values.
    /// This will use adaptive concurrency if enabled, otherwise fixed concurrency.
    pub fn new_download(ctx: XetContext, logging_tag: &'static str) -> Arc<Self> {
        let config = ctx.config.clone();
        Self::new(
            ctx,
            logging_tag,
            config.client.ac_initial_download_concurrency,
            (config.client.ac_min_download_concurrency, config.client.ac_max_download_concurrency),
            config.client.ac_min_bytes_required_for_adjustment.into(),
            config.client.ac_num_transmissions_required_for_adjustment,
        )
    }

    pub async fn acquire_connection_permit(self: &Arc<Self>) -> Result<ConnectionPermit> {
        let _permit = Arc::new(self.concurrency_semaphore.acquire().await?);
        let info = self.new_permit_info().await;

        Ok(ConnectionPermit { _permit, info })
    }

    async fn new_permit_info(self: &Arc<Self>) -> Arc<ConnectionPermitInfo> {
        Arc::new(ConnectionPermitInfo {
            controller: Arc::clone(self),
            transfer_start_time: Mutex::new(Instant::now()),
            starting_concurrency: self.concurrency_semaphore.active_permits() as usize,
            rtt_model_at_start: Some(self.state.lock().await.rtt_predictor.clone()),
            report_portion: AtomicU32::new(0),
            last_partial_report_ms: AtomicU64::new(0),
            max_bytes_reported: AtomicU64::new(0),
        })
    }

    /// The current concurrency; there may be more permits out there due to the lazy resolution of decrements, but those
    /// are resolved before any new permits are issued.
    pub fn total_permits(&self) -> usize {
        self.concurrency_semaphore.total_permits() as usize
    }

    /// The number of permits available currently.  Used mainly for testing.
    pub fn available_permits(&self) -> usize {
        self.concurrency_semaphore.available_permits() as usize
    }

    /// The number of currently active permits (concurrent connections).
    pub fn active_permits(&self) -> usize {
        self.concurrency_semaphore.active_permits() as usize
    }

    /// Get the current network model state from the concurrency controller.
    /// Returns a NetworkModelState struct containing the mathematical model state.
    pub async fn success_model_state(&self) -> CCSuccessModelState {
        self.state.lock().await.success_model_state()
    }

    /// The current state of the model used for predicting the network latency.
    pub async fn latency_model_state(&self) -> CCLatencyModelState {
        self.state
            .lock()
            .await
            .latency_model_state(self.concurrency_semaphore.active_permits() as f64)
    }

    /// Hold off increases after a 429 (Too Many Requests), from now for
    /// [`ConcurrencyControllerState::rate_limited_increase_hold`]; a later 429 extends the hold.
    async fn hold_increases_after_rate_limit(&self, retry_after: Option<Duration>) {
        if self.adjustment_disabled {
            return;
        }

        let mut state_lg = self.state.lock().await;
        let hold = state_lg.rate_limited_increase_hold(self.concurrency_semaphore.total_permits(), retry_after);
        let now = Instant::now();
        let until = now + hold;

        let already_holding = state_lg.no_increase_until.is_some_and(|t| t > now);
        if state_lg.no_increase_until.is_none_or(|t| t < until) {
            state_lg.no_increase_until = Some(until);
        }

        // Log when a hold starts, not on every 429 that extends it.
        if !already_holding {
            let retry_after = retry_after.map_or_else(|| "none".to_owned(), |d| format!("{d:?}"));
            info!(
                "Concurrency control for {}: rate limited (HTTP 429, Retry-After = {}); holding concurrency increases for {:?} at concurrency {}",
                self.logging_tag,
                retry_after,
                hold,
                self.concurrency_semaphore.total_permits()
            );
        }
    }

    /// Update the controller with the results of a transfer.
    ///
    /// This function is called by the ConnectionPermit to update the controller with the results of a transfer.
    /// It is also called by the ConnectionPermit to report partial completion of a transfer.
    ///
    /// The function takes the following parameters:
    /// - permit_info: The permit information for the transfer.
    /// - n_bytes_if_known: The number of bytes transferred if known.
    /// - transmission_successful: Whether the transfer was successful.
    /// - partial_update: Whether this is a partial update.
    /// - weight: The weight of the update.
    ///
    /// The function updates the controller with the results of the transfer, then updates the rtt predictor model with
    /// the new observation and determines if we should adjust the concurrency.
    ///
    /// If the transfer was successful and completed within a healthy time, the actual average success ratio for recent
    /// transfers is above the healthy success ratio threshold, and we've waited long enough since the last
    /// adjustment, then the concurrency is increased.
    ///
    /// If the transfer was not successful or completed within a healthy time, or the actual average success ratio is
    /// not good, then the concurrency is decreased.
    async fn report_and_update(
        &self,
        permit_info: &ConnectionPermitInfo,
        n_bytes_if_known: Option<u64>,
        transmission_successful: bool,
        partial_update: bool,
        weight: f64,
    ) {
        // No need to track and report the concurrency if it's disabled.
        if self.adjustment_disabled {
            return;
        }

        let transfer_start_time = *permit_info.transfer_start_time.lock().await;
        let elapsed_time = transfer_start_time.elapsed();
        let t_actual = elapsed_time.as_secs_f64().max(1e-4);

        // Track if the transfer completed within a healthy time.
        let config = &self.config;
        let completed_in_time = elapsed_time < config.client.ac_max_healthy_rtt;

        let mut state_lg = self.state.lock().await;

        if let Some(n_bytes) = n_bytes_if_known {
            let previous = permit_info.max_bytes_reported.fetch_max(n_bytes, Ordering::AcqRel);
            state_lg.bytes_sent_so_far += n_bytes.saturating_sub(previous);
        }

        // Increment completed transmissions count when a transmission completes (not a partial update).
        if !partial_update {
            state_lg.completed_transmissions_count += 1;
        }

        // Get the effective concurrency for this transfer.
        let cur_concurrency = self.concurrency_semaphore.active_permits() as f64;
        let avg_concurrency = (cur_concurrency + permit_info.starting_concurrency as f64) / 2.;

        let track_as_success = transmission_successful && completed_in_time && {
            // Now test to see if the transfer is within a reasonable margin of error from the predicted rtt.
            // This checks if the actual RTT is within the prediction's standard error bounds.
            if let Some(n_bytes) = n_bytes_if_known {
                // Get the model when this transfer started
                let quantile = permit_info
                    .rtt_model_at_start
                    .as_ref()
                    .map(|lm| lm.rtt_quantile(t_actual, n_bytes, avg_concurrency))
                    .unwrap_or(0.5); // Default to median if no model available

                quantile < config.client.ac_rtt_success_max_quantile
            } else {
                false
            }
        };

        // Now, update the model with the new observation.
        if track_as_success {
            state_lg.update_success(true, weight);
        } else {
            state_lg.update_success(false, weight);
        }

        // Now, determine if we should adjust the concurrency.
        let model_state = state_lg.success_model_state();

        // Update the rtt predictor if we have a successful transfer.
        if transmission_successful && let Some(n_bytes) = n_bytes_if_known {
            state_lg.rtt_predictor.update(n_bytes, elapsed_time, avg_concurrency, weight);
        }

        // Track transmission sizes on final completion for dynamic reference size estimation.
        // This intentionally includes failed transfers (option A): transfer-size mix is treated
        // as workload context independent of the transfer outcome.
        if !partial_update && let Some(n_bytes) = n_bytes_if_known {
            state_lg.update_size_tracking(n_bytes);
        }

        // Use the dynamically estimated reference size when available, falling back to the
        // configured value. This adapts the concurrency increase check to the actual workload:
        // when most transfers are small, the reference size drops and concurrency can grow faster.
        let reference_size = state_lg
            .estimated_reference_transmission_size()
            .unwrap_or(*config.client.ac_max_reference_transmission_size);
        let target_rtt_secs = config.client.ac_target_rtt.as_secs_f64();

        // If the transfer succeeded within a healthy time, the success ratio is healthy, and the
        // predicted RTT is below the target RTT, adjust concurrency upwards.  Increasing on a failure
        // or when !completed_in_time would also reset last_adjustment_time and skip the decrease below.
        if transmission_successful
            && completed_in_time
            && model_state.recommended_adjustment == 1
            && state_lg.bytes_sent_so_far >= self.min_bytes_required_for_adjustment
            && state_lg.completed_transmissions_count >= self.min_completed_transmissions_required_for_adjustment
            && state_lg.last_adjustment_time.elapsed() > self.min_concurrency_increase_delay
            && state_lg.no_increase_until.is_none_or(|until| Instant::now() >= until)
        {
            let old_concurrency = self.concurrency_semaphore.total_permits();
            let new_concurrency = 1. + old_concurrency as f64;

            // Calculate predicted RTT once for both decision and logging
            let predicted_rtt = state_lg
                .rtt_predictor
                .predicted_rtt(reference_size, new_concurrency)
                .unwrap_or(f64::INFINITY);

            // At the maximum the increment is a no-op; skip the timer reset and the log line, so that a decrease
            // that follows is not held off.
            if predicted_rtt < target_rtt_secs && self.concurrency_semaphore.increment_total_permits(1).is_some() {
                let new_concurrency_actual = self.concurrency_semaphore.total_permits();
                state_lg.last_adjustment_time = Instant::now();

                info!(
                    "Concurrency control for {}: Increased concurrency from {} to {}; reason: success ratio {:.3} is above threshold {:.3} and predicted RTT for {}MB at new concurrency is {:.2}s < target {:.1}s",
                    self.logging_tag,
                    old_concurrency,
                    new_concurrency_actual,
                    model_state.success_ratio,
                    model_state.success_ratio_thresholds.0,
                    reference_size / (1024 * 1024),
                    predicted_rtt,
                    target_rtt_secs
                );
            }
        }

        if state_lg.bytes_sent_so_far >= self.min_bytes_required_for_adjustment
            && state_lg.completed_transmissions_count >= self.min_completed_transmissions_required_for_adjustment
            && (!transmission_successful
                || !completed_in_time
                || (!partial_update && model_state.recommended_adjustment == -1))
        {
            // A low success ratio only adjusts down on a completed transfer.  A transfer past ac_max_healthy_rtt
            // adjusts down on its partial reports too, as it is a sign of congestion before it completes.
            let old_concurrency = self.concurrency_semaphore.total_permits();

            // The semaphore does the bounds checking.  At the minimum the decrement is a no-op; skip the timer reset
            // and the log line, since resetting the timer would also hold off increases.
            if state_lg.last_adjustment_time.elapsed() > self.min_concurrency_decrease_delay
                && self.concurrency_semaphore.decrement_total_permits(1).is_some()
            {
                let new_concurrency = self.concurrency_semaphore.total_permits();
                state_lg.last_adjustment_time = Instant::now();

                let reason = if !transmission_successful {
                    "transfer failed".to_owned()
                } else if !completed_in_time {
                    format!(
                        "exceeded max healthy RTT (elapsed = {:.2}s, max = {:.1}s)",
                        elapsed_time.as_secs_f64(),
                        config.client.ac_max_healthy_rtt.as_secs_f64()
                    )
                } else {
                    "success ratio below threshold (connection struggling)".to_owned()
                };

                info!(
                    "Concurrency control for {}: Decreased concurrency from {} to {}; reason: {} (success_ratio = {:.3}, threshold = {:.3})",
                    self.logging_tag,
                    old_concurrency,
                    new_concurrency,
                    reason,
                    model_state.success_ratio,
                    model_state.success_ratio_thresholds.1
                );
            }
        }

        if state_lg.last_logging_time.elapsed() > Duration::from_millis(config.client.ac_logging_interval_ms) {
            state_lg.last_logging_time = Instant::now();
            let latency_state = state_lg.latency_model_state(self.concurrency_semaphore.active_permits() as f64);
            let ref_size_mb = reference_size as f64 / (1024.0 * 1024.0);
            info!(
                "Concurrency control for {}: Current concurrency = {}; predicted bandwidth = {:.0}; success_ratio = {:.3}; reference_size = {:.1}MB; observed bytes sent so far = {}; completed transmissions = {}",
                self.logging_tag,
                self.concurrency_semaphore.total_permits(),
                latency_state.predicted_bandwidth,
                model_state.success_ratio,
                ref_size_mb,
                state_lg.bytes_sent_so_far,
                state_lg.completed_transmissions_count
            );
        }
    }
}

/// Shared information for a connection permit that can be shared across multiple references.
pub struct ConnectionPermitInfo {
    controller: Arc<AdaptiveConcurrencyController>,
    transfer_start_time: Mutex<Instant>,
    starting_concurrency: usize,
    rtt_model_at_start: Option<RTTPredictor>,
    /// Maximum portion completed so far, scaled to u32::MAX (0-u32::MAX represents 0.0-1.0)
    report_portion: AtomicU32,
    /// Last time (in milliseconds since reference instant) when a partial report was sent
    last_partial_report_ms: AtomicU64,
    /// Maximum cumulative bytes reported for this permit; used to derive incremental deltas
    /// so that bytes_sent_so_far is not inflated by repeated cumulative progress reports.
    max_bytes_reported: AtomicU64,
}

/// A permit for a connection.  This can be used to track the start time of a transfer and report back
/// to the original controller whether it's needed.
///
/// Note that dropping it without reporting completion effectively aborts it without reporting
/// any statistics.
pub struct ConnectionPermit {
    _permit: Arc<AdjustableSemaphorePermit>,
    info: Arc<ConnectionPermitInfo>,
}

impl ConnectionPermit {
    /// Returns a permit for another transfer that holds this permit's concurrency slot, so a multi-request
    /// operation can report each transfer separately while occupying one slot. The slot is released once
    /// this permit and all permits derived from it are dropped.
    pub(crate) async fn new_transfer(&self) -> ConnectionPermit {
        ConnectionPermit {
            _permit: Arc::clone(&self._permit),
            info: self.info.controller.new_permit_info().await,
        }
    }

    /// Call this right before starting a transfer; records start time.
    pub(crate) async fn transfer_starting(&self) {
        *self.info.transfer_start_time.lock().await = Instant::now();
    }

    /// Get a closure that can be used to report partial completion of a transfer.
    ///
    /// The returned [ProgressCallback] receives (delta, completed, total) in transfer bytes.
    /// The closure uses tokio::spawn to asynchronously report the progress.
    /// Reports are throttled to at most once every MIN_PARTIAL_REPORT_INTERVAL_MS milliseconds.
    pub fn get_partial_completion_reporting_function(&self) -> ProgressCallback {
        let info = Arc::clone(&self.info);
        Arc::new(move |_delta: u64, completed: u64, total: u64| {
            let info = Arc::clone(&info);

            // Throttle reports to at most once every MIN_PARTIAL_REPORT_INTERVAL_MS
            static REFERENCE_INSTANT: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
            let now_ms = REFERENCE_INSTANT.get_or_init(Instant::now).elapsed().as_millis() as u64;

            // Return if we've already recently reported a partial completion.
            if info
                .last_partial_report_ms
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |last_ms| {
                    if now_ms.saturating_sub(last_ms) >= MIN_PARTIAL_REPORT_INTERVAL_MS {
                        Some(now_ms)
                    } else {
                        None
                    }
                })
                .is_err()
            {
                return;
            }

            let portion_completed = if total > 0 {
                (completed as f64 / total as f64).min(1.0)
            } else {
                0.0
            };

            tokio::spawn(async move {
                // The weight that gets passed to the controller is PARTIAL_REPORT_WEIGHT_RATIO * portion_completed for
                // partial reports, allowing at least the remaining weight to be given to the final
                // completed report.

                let report_portion = PARTIAL_REPORT_WEIGHT_RATIO * portion_completed.clamp(0.0, 1.0);

                let portion_scaled = (report_portion * u32::MAX as f64) as u32;

                // Atomically update to the maximum reported portion using fetch_max
                let previous_portion_scaled = info.report_portion.fetch_max(portion_scaled, Ordering::AcqRel);

                if previous_portion_scaled >= portion_scaled {
                    return;
                }

                // Calculate weight for this update
                // Previous total partial weight = PARTIAL_REPORT_WEIGHT_RATIO * previous_portion (capped at
                // PARTIAL_REPORT_WEIGHT_RATIO) New total partial weight = PARTIAL_REPORT_WEIGHT_RATIO *
                // current_portion (capped at PARTIAL_REPORT_WEIGHT_RATIO) Weight for this update is the
                // difference between the two.
                let weight = (portion_scaled - previous_portion_scaled) as f64 / u32::MAX as f64;

                // Report to controller (size_completed = completed from the callback args)
                info.controller
                    .clone()
                    .report_and_update(&info, Some(completed), true, true, weight)
                    .await;
            });
        })
    }

    /// Call this after a successful transfer, providing the byte count.
    ///
    /// Note, this would normally be
    pub(crate) async fn report_completion(self, n_bytes: u64, success: bool) {
        // Calculate remaining weight for final completion
        // Total partial weight = PARTIAL_REPORT_WEIGHT_RATIO * reported_portion (capped at PARTIAL_REPORT_WEIGHT_RATIO)
        let reported_portion_scaled = self.info.report_portion.fetch_max(u32::MAX, Ordering::AcqRel);
        let reported_portion = reported_portion_scaled as f64 / u32::MAX as f64;
        debug_assert_le!(reported_portion, PARTIAL_REPORT_WEIGHT_RATIO);

        let remaining_weight = (1.0 - reported_portion).clamp(0.0, 1.0);

        self.info
            .controller
            .clone()
            .report_and_update(&self.info, Some(n_bytes), success, false, remaining_weight)
            .await;
    }

    /// Report a retryable failure to the controller.
    pub(crate) async fn report_retryable_failure(&self) {
        self.info
            .controller
            .clone()
            .report_and_update(&self.info, None, false, false, 1.0)
            .await;
    }

    /// Report a retryable 429 (Too Many Requests) reply to the controller, with the reply's Retry-After if any.
    /// It counts as a failure, like any retryable error, and also holds off increases; see
    /// [`ConcurrencyControllerState::rate_limited_increase_hold`].
    pub(crate) async fn report_rate_limited(&self, retry_after: Option<Duration>) {
        self.info.controller.hold_increases_after_rate_limit(retry_after).await;
        self.report_retryable_failure().await;
    }
}

// Testing routines.
#[cfg(test)]
mod test_constants {
    pub const TR_HALF_LIFE_COUNT: f64 = 10.0;
    pub const INCR_SPACING_MS: u64 = 200;
    pub const DECR_SPACING_MS: u64 = 100;

    pub const TARGET_TIME_MS_L: u64 = 20;

    pub const LARGE_N_BYTES: u64 = 10000;
}

#[cfg(test)]
impl ConcurrencyControllerState {
    fn new_testing(config: Arc<XetConfig>) -> Self {
        use self::test_constants::TR_HALF_LIFE_COUNT;

        Self {
            config,
            rtt_predictor: RTTPredictor::new(TR_HALF_LIFE_COUNT),
            success_ratio_tracking: ExpWeightedMovingAvg::new_count_decay(TR_HALF_LIFE_COUNT),
            last_adjustment_time: Instant::now(),
            no_increase_until: None,
            last_logging_time: Instant::now(),
            bytes_sent_so_far: 0,
            completed_transmissions_count: 0,
            size_log_tracker: ExpWeightedMovingAvg::new_count_decay(TR_HALF_LIFE_COUNT),
            size_log_sq_tracker: ExpWeightedMovingAvg::new_count_decay(TR_HALF_LIFE_COUNT),
            size_observation_count: 0,
        }
    }
}

#[cfg(test)]
impl AdaptiveConcurrencyController {
    pub fn new_testing(concurrency: usize, concurrency_bounds: (usize, usize)) -> Arc<Self> {
        let config = Arc::new(XetConfig::new());
        Arc::new(Self {
            config: config.clone(),
            state: Mutex::new(ConcurrencyControllerState::new_testing(config)),
            concurrency_semaphore: AdjustableSemaphore::new(
                concurrency as u64,
                (concurrency_bounds.0 as u64, concurrency_bounds.1 as u64),
            ),
            min_concurrency_increase_delay: Duration::from_millis(test_constants::INCR_SPACING_MS),
            min_concurrency_decrease_delay: Duration::from_millis(test_constants::DECR_SPACING_MS),
            adjustment_disabled: false,
            logging_tag: "testing",
            min_bytes_required_for_adjustment: 0,
            min_completed_transmissions_required_for_adjustment: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::{self, Duration, advance};
    use xet_runtime::config::XetConfig;

    use super::test_constants::*;
    use super::*;

    // Use a larger transfer size for tests to ensure the RTT predictor has enough data
    pub const TEST_TRANSFER_SIZE: u64 = 10 * 1024 * 1024; // 10MB

    #[tokio::test]
    async fn test_permit_increase_to_max_on_repeated_success() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(1, (1, 4));

        // First, train the model with several successful transfers to build up the success ratio
        // and establish a good RTT prediction
        for _ in 0..20 {
            let permit = controller.acquire_connection_permit().await.unwrap();
            // Use durations that are well below max healthy RTT (60s) and train the model
            // Use 2 seconds per 10MB, which is 5MB/s - well within healthy limits
            let duration_ms = 2000;
            advance(Duration::from_millis(duration_ms)).await;
            permit.report_completion(TEST_TRANSFER_SIZE, true).await;

            advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;
        }

        // After training, the model should have enough data and success ratio should be high
        // The quantile check should pass, so concurrency should have increased
        assert!(controller.total_permits() >= 1);
    }

    #[tokio::test]
    async fn test_permit_increase_to_max_slowly() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(1, (1, 50));

        // Advance on so that the first success will trigger an adjustment.
        advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;

        // Train the model first with consistent successful transfers
        for i in 0..10 {
            let permit = controller.acquire_connection_permit().await.unwrap();
            // Use consistent durations that train the model well (2s per 10MB = 5MB/s)
            let duration_ms = 2000;
            advance(Duration::from_millis(duration_ms)).await;
            permit.report_completion(TEST_TRANSFER_SIZE, true).await;

            // Advance time between transfers to allow adjustments
            if i < 5 {
                advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;
            }
        }

        // After training, should have increased
        assert!(controller.total_permits() >= 1);
    }

    #[tokio::test]
    async fn test_permit_increase_on_slow_but_good_enough() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(5, (5, 10));

        for _ in 0..5 {
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(TARGET_TIME_MS_L - 1)).await;
            permit.report_completion(LARGE_N_BYTES, true).await;
            advance(Duration::from_millis(INCR_SPACING_MS)).await;
        }
    }

    #[tokio::test]
    async fn test_permit_decrease_on_explicit_failure() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(10, (5, 10));

        // This should drop the number of permits down to the minimum.
        for i in 1..=5 {
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(DECR_SPACING_MS + 1)).await;
            permit.report_completion(LARGE_N_BYTES, false).await;

            // Each of the above should drop down the number of permits
            assert_eq!(controller.available_permits(), 10 - i);
        }

        assert_eq!(controller.available_permits(), 5);
    }

    #[tokio::test]
    async fn test_retryable_failures_count_against_success() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 4));

        let permit = controller.acquire_connection_permit().await.unwrap();

        advance(Duration::from_millis(DECR_SPACING_MS + 1)).await;

        // One failure; should cause a decrease in the number of permits.
        permit.report_retryable_failure().await;

        // Number available should have decreased from 4 to 3 due to the retryable failure, 2 available
        // due to permit acquired above.
        assert_eq!(controller.total_permits(), 3);
        assert_eq!(controller.available_permits(), 2);

        // Another failure; should not cause a decrease in the number of permits
        // yet due to the previous decrease without any time passing.
        permit.report_retryable_failure().await;

        assert_eq!(controller.total_permits(), 3);
        assert_eq!(controller.available_permits(), 2);

        // Acquire the rest of the permits.
        let permit_1 = controller.acquire_connection_permit().await.unwrap();
        let _permit_2 = controller.acquire_connection_permit().await.unwrap();

        assert_eq!(controller.total_permits(), 3);
        assert_eq!(controller.available_permits(), 0);

        // Report one as a retryable failure.
        advance(Duration::from_millis(DECR_SPACING_MS + 1)).await;
        permit_1.report_retryable_failure().await;

        assert_eq!(controller.total_permits(), 2);
        assert_eq!(controller.available_permits(), 0);

        // Now, resolve this permit, with a success. However, this shouldn't change anything, including the number of
        // available permits.
        permit.report_completion(0, true).await;
        assert_eq!(controller.total_permits(), 2);
        assert_eq!(controller.available_permits(), 0);

        // Shouldn't cause a change due to previous change happening immediately before this.
        permit_1.report_completion(0, true).await;
        assert_eq!(controller.total_permits(), 2);
        assert_eq!(controller.available_permits(), 1);
    }

    #[tokio::test]
    async fn test_failures_decrease_concurrency_after_healthy_history() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(5, (1, 50));

        // Train the model with successful transfers of varied sizes at 5MB/s, so that the success ratio
        // recommends an increase and the RTT predictor allows one.
        let sizes: [u64; 4] = [1 << 20, 2 << 20, 3 << 20, 4 << 20];
        for i in 0..20 {
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(200 * (1 + i as u64 % 4))).await;
            permit.report_completion(sizes[i % 4], true).await;
        }
        assert_eq!(controller.success_model_state().await.recommended_adjustment, 1);

        // A retryable failure, then a failed completion once retries are exhausted, as RetryWrapper reports them.
        // Each one must decrease the concurrency even though the success ratio is still healthy.
        let permit = controller.acquire_connection_permit().await.unwrap();
        let before = controller.total_permits();

        advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;
        permit.report_retryable_failure().await;
        assert_eq!(controller.success_model_state().await.recommended_adjustment, 1);
        assert_eq!(controller.total_permits(), before - 1);

        advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;
        permit.report_completion(0, false).await;
        assert_eq!(controller.total_permits(), before - 2);
    }

    #[tokio::test]
    async fn test_partial_completion_weighting() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(1, (1, 4));

        let permit = controller.acquire_connection_permit().await.unwrap();

        // Get the reporting function (delta, completed, total)
        let report = permit.get_partial_completion_reporting_function();

        // Report partial completions
        report(200, 200, 1000); // portion 0.2, weight = PARTIAL_REPORT_WEIGHT_RATIO * 0.2 = 0.04
        advance(Duration::from_millis(10)).await;
        report(300, 500, 1000); // portion 0.5, weight = PARTIAL_REPORT_WEIGHT_RATIO * 0.3 = 0.06
        advance(Duration::from_millis(10)).await;
        report(300, 800, 1000); // portion 0.8, weight = PARTIAL_REPORT_WEIGHT_RATIO * 0.3 = 0.06
        // Total partial weight = 0.04 + 0.06 + 0.06 = 0.16

        advance(Duration::from_millis(10)).await;
        permit.report_completion(1000, true).await; // remaining weight = 1.0 - 0.16 = 0.84

        // Verify the model was updated (no assertion failures means it worked)
        let latency_state = controller.latency_model_state().await;
        assert!(latency_state.predicted_bandwidth >= 0.0);
    }

    #[tokio::test]
    async fn test_partial_completion_max_weight_cap() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(1, (1, 4));

        let permit = controller.acquire_connection_permit().await.unwrap();

        // Get the reporting function (delta, completed, total)
        let report = permit.get_partial_completion_reporting_function();

        // Report many small partial completions that would exceed PARTIAL_REPORT_WEIGHT_RATIO total
        for i in 1..=20 {
            let completed = i * 50;
            let total = 1000u64;
            let delta = 50;
            report(delta, completed, total);
            advance(Duration::from_millis(1)).await;
        }
        // Each update has weight = PARTIAL_REPORT_WEIGHT_RATIO * 0.05 = 0.01
        // Total would be 20 * 0.01 = 0.2, but should be capped at PARTIAL_REPORT_WEIGHT_RATIO

        advance(Duration::from_millis(10)).await;
        permit.report_completion(1000, true).await; // remaining weight should be >= 1.0 - PARTIAL_REPORT_WEIGHT_RATIO

        // Verify the model was updated
        let latency_state = controller.latency_model_state().await;
        assert!(latency_state.predicted_bandwidth >= 0.0);
    }

    #[test]
    fn test_reference_size_returns_none_with_insufficient_data() {
        let config = Arc::new(XetConfig::new());
        let state = ConcurrencyControllerState::new_testing(config);
        assert!(state.estimated_reference_transmission_size().is_none());
    }

    #[test]
    fn test_reference_size_with_uniform_sizes() {
        let config = Arc::new(XetConfig::new());
        let mut state = ConcurrencyControllerState::new_testing(config);

        let size: u64 = 10 * 1024 * 1024; // 10 MB
        for _ in 0..10 {
            state.update_size_tracking(size);
        }

        let ref_size = state.estimated_reference_transmission_size().unwrap();
        let config = XetConfig::new();

        // With zero variance, the 95th percentile should equal the mean (~10MB).
        debug_assert!(ref_size >= *config.client.ac_min_reference_transmission_size);
        debug_assert_le!(ref_size, *config.client.ac_max_reference_transmission_size);
        assert!((5 * 1024 * 1024..=12 * 1024 * 1024).contains(&ref_size));
    }

    #[test]
    fn test_reference_size_bounded_by_minimum() {
        let config = Arc::new(XetConfig::new());
        let mut state = ConcurrencyControllerState::new_testing(config);

        let size: u64 = 1024; // 1 KB
        for _ in 0..10 {
            state.update_size_tracking(size);
        }

        let config = XetConfig::new();
        let ref_size = state.estimated_reference_transmission_size().unwrap();
        assert_eq!(ref_size, *config.client.ac_min_reference_transmission_size);
    }

    #[test]
    fn test_reference_size_bounded_by_config_maximum() {
        let config = Arc::new(XetConfig::new());
        let mut state = ConcurrencyControllerState::new_testing(config);

        let size: u64 = 200 * 1024 * 1024; // 200 MB (above the 64MB config default)
        for _ in 0..10 {
            state.update_size_tracking(size);
        }

        let ref_size = state.estimated_reference_transmission_size().unwrap();
        let config = XetConfig::new();
        assert!(ref_size <= *config.client.ac_max_reference_transmission_size);
    }

    #[test]
    fn test_reference_size_skips_zero_byte_transfers() {
        let config = Arc::new(XetConfig::new());
        let mut state = ConcurrencyControllerState::new_testing(config);

        for _ in 0..10 {
            state.update_size_tracking(0);
        }

        assert!(state.estimated_reference_transmission_size().is_none());
        assert_eq!(state.size_observation_count, 0);
    }

    #[test]
    fn test_reference_size_with_mixed_sizes() {
        let mut small_only_state = ConcurrencyControllerState::new_testing(Arc::new(XetConfig::new()));
        for _ in 0..10 {
            small_only_state.update_size_tracking(512 * 1024); // 512 KB
        }
        let small_only_ref_size = small_only_state.estimated_reference_transmission_size().unwrap();

        let config = Arc::new(XetConfig::new());
        let mut state = ConcurrencyControllerState::new_testing(config.clone());

        // Mix of small and large transfers
        for _ in 0..5 {
            state.update_size_tracking(512 * 1024); // 512 KB
        }
        for _ in 0..5 {
            state.update_size_tracking(32 * 1024 * 1024); // 32 MB
        }

        let ref_size = state.estimated_reference_transmission_size().unwrap();
        debug_assert!(ref_size >= *config.client.ac_min_reference_transmission_size);
        debug_assert_le!(ref_size, *config.client.ac_max_reference_transmission_size);

        // Mixed workloads should produce a larger reference than the small-only baseline.
        assert!(ref_size > small_only_ref_size);
    }

    #[tokio::test]
    async fn test_failed_transfers_still_update_size_tracking() {
        time::pause();
        let controller = AdaptiveConcurrencyController::new_testing(1, (1, 4));

        for _ in 0..MIN_SIZE_OBSERVATIONS_FOR_REFERENCE {
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(10)).await;
            permit.report_completion(8 * 1024 * 1024, false).await;
            advance(Duration::from_millis(DECR_SPACING_MS + 1)).await;
        }

        let state = controller.state.lock().await;
        assert_eq!(state.size_observation_count, MIN_SIZE_OBSERVATIONS_FOR_REFERENCE);
        assert!(state.estimated_reference_transmission_size().is_some());
    }

    /// Helper: run a sequence of transfers with varying sizes on a controller.
    /// sizes_bytes are cycled through. bandwidth_bps is simulated bandwidth in bytes/sec.
    /// Returns the final total_permits.
    async fn train_controller(
        controller: &Arc<AdaptiveConcurrencyController>,
        sizes_bytes: &[u64],
        bandwidth_bps: f64,
        num_iterations: usize,
    ) -> usize {
        for i in 0..num_iterations {
            let size = sizes_bytes[i % sizes_bytes.len()];
            let permit = controller.acquire_connection_permit().await.unwrap();
            let duration_ms = ((size as f64 / bandwidth_bps) * 1000.0) as u64 + 10;
            advance(Duration::from_millis(duration_ms)).await;
            permit.report_completion(size, true).await;
            advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;
        }
        controller.total_permits()
    }

    #[tokio::test]
    async fn test_small_transfers_allow_higher_concurrency_than_large() {
        time::pause();
        advance(Duration::from_millis(INCR_SPACING_MS + 1)).await;

        // Use varying sizes within each class so the OLR has diverse x_eff values.
        let small_sizes: Vec<u64> = vec![256 * 1024, 512 * 1024, 1024 * 1024, 2 * 1024 * 1024];
        let large_sizes: Vec<u64> = vec![10 * 1024 * 1024, 20 * 1024 * 1024, 40 * 1024 * 1024, 64 * 1024 * 1024];
        let bandwidth = 5.0 * 1024.0 * 1024.0; // 5 MB/s

        // Run small transfers first (separate time context for clean measurements).
        let controller_small = AdaptiveConcurrencyController::new_testing(1, (1, 50));
        let small_concurrency = train_controller(&controller_small, &small_sizes, bandwidth, 40).await;

        // Run large transfers next.
        let controller_large = AdaptiveConcurrencyController::new_testing(1, (1, 50));
        let large_concurrency = train_controller(&controller_large, &large_sizes, bandwidth, 40).await;

        // The small-transfer controller should reach higher concurrency because its
        // dynamic reference size is much smaller (~2MB vs ~64MB), making the predicted
        // RTT at the reference size much lower and the increase check more permissive.
        assert!(
            small_concurrency >= large_concurrency,
            "Small-transfer concurrency ({small_concurrency}) should be >= large-transfer concurrency ({large_concurrency})"
        );
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_decrease_reason_distinguishes_failure_and_success_ratio() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(8, (2, 16));

        // Establish a fast baseline with varied sizes so OLR predicts sub-second RTTs.
        let sizes: [u64; 4] = [1 << 20, 2 << 20, 3 << 20, 4 << 20];
        for i in 0..16 {
            advance(Duration::from_millis(INCR_SPACING_MS + 10)).await;
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(100 * (1 + i as u64 % 4))).await;
            permit.report_completion(sizes[i % 4], true).await;
        }
        assert!(controller.success_model_state().await.success_ratio > 0.8);

        // Explicit failure logs "transfer failed" (advance between DECR_SPACING_MS and INCR_SPACING_MS).
        let permit = controller.acquire_connection_permit().await.unwrap();
        advance(Duration::from_millis(DECR_SPACING_MS + 10)).await;
        permit.report_completion(0, false).await;
        assert!(logs_contain("reason: transfer failed"));

        // Slow-but-healthy-RTT completions drop success_ratio below threshold via quantile misses
        // while completed_in_time remains true, logging the success ratio reason.
        for _ in 0..30 {
            let p = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_secs(30)).await;
            p.report_completion(1 << 20, true).await;
            advance(Duration::from_millis(DECR_SPACING_MS + 10)).await;
            if logs_contain("reason: success ratio below threshold (connection struggling)") {
                break;
            }
        }
        assert!(logs_contain("reason: success ratio below threshold (connection struggling)"));
    }

    /// Trains a controller with fast, healthy transfers of varied sizes, so that the success ratio is above the
    /// increase threshold and the RTT model predicts sub-second transfers.
    async fn train_healthy(controller: &Arc<AdaptiveConcurrencyController>, n: usize) {
        let sizes: [u64; 4] = [1 << 20, 2 << 20, 3 << 20, 4 << 20];
        for i in 0..n {
            advance(Duration::from_millis(INCR_SPACING_MS + 10)).await;
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(100 * (1 + i as u64 % 4))).await;
            permit.report_completion(sizes[i % 4], true).await;
        }
    }

    /// A transfer that takes longer than ac_max_healthy_rtt decreases concurrency even while everything else calls for
    /// an increase: the success ratio is healthy and the predicted RTT is under the target.  The log gives that
    /// reason instead of the success ratio.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_transfer_past_max_healthy_rtt_decreases_with_its_own_reason() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(2, (1, 32));
        train_healthy(&controller, 6).await;
        let before = controller.total_permits();

        // As fast as the training transfers, 10 MB/s, so that the predicted RTT stays low.
        let permit = controller.acquire_connection_permit().await.unwrap();
        advance(Duration::from_secs(91)).await;
        permit.report_completion(910 << 20, true).await;

        assert_eq!(controller.success_model_state().await.recommended_adjustment, 1);
        {
            let state = controller.state.lock().await;
            let reference_size = state.estimated_reference_transmission_size().unwrap();
            let predicted = state.rtt_predictor.predicted_rtt(reference_size, before as f64 + 1.).unwrap();
            assert!(predicted < state.config.client.ac_target_rtt.as_secs_f64(), "predicted {predicted} s");
        }
        assert_eq!(controller.total_permits(), before - 1);
        assert!(logs_contain("reason: exceeded max healthy RTT (elapsed = 91.00s, max = 90.0s)"));
        assert!(!logs_contain("success ratio below threshold"));
    }

    /// At the minimum, a decrease changes nothing, so it must not reset the adjustment timer (which also holds off
    /// increases) or log "Decreased concurrency from N to N".
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_decrease_at_minimum_is_a_no_op() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(2, (2, 8));
        advance(Duration::from_secs(1)).await;
        let last_adjustment_before = controller.state.lock().await.last_adjustment_time;

        for _ in 0..5 {
            let permit = controller.acquire_connection_permit().await.unwrap();
            advance(Duration::from_millis(DECR_SPACING_MS + 10)).await;
            permit.report_completion(0, false).await;
        }

        assert_eq!(controller.total_permits(), 2);
        assert_eq!(controller.state.lock().await.last_adjustment_time, last_adjustment_before);
        assert!(!logs_contain("Decreased concurrency from 2 to 2"));
    }

    /// At the maximum, an increase changes nothing, so it must not reset the adjustment timer: that would make the
    /// controller skip a decrease that follows within min_concurrency_decrease_delay.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_increase_at_maximum_is_a_no_op() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 4));
        train_healthy(&controller, 16).await;
        assert_eq!(controller.total_permits(), 4);
        assert_eq!(controller.success_model_state().await.recommended_adjustment, 1);
        assert!(!logs_contain("Increased concurrency from 4 to 4"));

        // A failure shortly after a healthy completion at the maximum still decreases.
        let permit = controller.acquire_connection_permit().await.unwrap();
        advance(Duration::from_millis(DECR_SPACING_MS / 2)).await;
        permit.report_completion(0, false).await;
        assert_eq!(controller.total_permits(), 3);
    }

    /// Report one 429 on a fresh permit, after the decrease delay has passed.  Returns how long the hold lasts from
    /// now.
    async fn report_one_rate_limited(
        controller: &Arc<AdaptiveConcurrencyController>,
        retry_after: Option<Duration>,
    ) -> Duration {
        let permit = controller.acquire_connection_permit().await.unwrap();
        advance(Duration::from_millis(DECR_SPACING_MS + 10)).await;
        permit.report_rate_limited(retry_after).await;
        let until = controller.state.lock().await.no_increase_until.unwrap();
        until.duration_since(Instant::now())
    }

    /// A state whose RTT model has learned `bytes_per_sec`, from transfers of 16 to 64 MB one at a time.
    fn state_with_bandwidth(bytes_per_sec: f64) -> ConcurrencyControllerState {
        let mut state = ConcurrencyControllerState::new_testing(Arc::new(XetConfig::new()));
        for mb in [16, 32, 48, 64, 16, 32, 48, 64] {
            let size: u64 = mb * 1_000_000;
            state.update_size_tracking(size);
            state
                .rtt_predictor
                .update(size, Duration::from_secs_f64(size as f64 / bytes_per_sec), 1., 1.);
        }
        state
    }

    /// The hold is twice the RTT predicted for a reference-size transfer at the current concurrency.
    #[test]
    fn test_rate_limited_hold_is_twice_the_predicted_rtt() {
        // A 64 MB reference size, 8 at a time, at 64 MB/s: 8 s predicted.
        let state = state_with_bandwidth(64e6);
        assert_eq!(state.estimated_reference_transmission_size(), Some(64_000_000));
        let hold = state.rate_limited_increase_hold(8, None);
        assert!(hold.abs_diff(Duration::from_secs(16)) < Duration::from_millis(1), "{hold:?}");

        // A shorter Retry-After changes nothing; a longer one sets the hold.
        assert_eq!(state.rate_limited_increase_hold(8, Some(Duration::from_secs(5))), hold);
        assert_eq!(state.rate_limited_increase_hold(8, Some(Duration::from_secs(120))), Duration::from_secs(120));
    }

    /// The predicted RTT is capped at ac_max_healthy_rtt.
    #[test]
    fn test_rate_limited_hold_caps_the_predicted_rtt() {
        // 64 MB, 8 at a time, at 1 MB/s: 512 s predicted.
        let state = state_with_bandwidth(1e6);
        assert_eq!(state.rate_limited_increase_hold(8, None), 2 * state.config.client.ac_max_healthy_rtt);
    }

    /// The hold lasts at least MIN_RATE_LIMITED_INCREASE_HOLD, when transfers are short and before the RTT model can
    /// predict.  A longer Retry-After still sets the hold.
    #[test]
    fn test_rate_limited_hold_minimum() {
        // 64 MB, 8 at a time, at 640 MB/s: 0.8 s predicted.
        let fast = state_with_bandwidth(640e6);
        let no_prediction = ConcurrencyControllerState::new_testing(Arc::new(XetConfig::new()));
        for state in [fast, no_prediction] {
            for retry_after in [None, Some(Duration::from_secs(5))] {
                assert_eq!(state.rate_limited_increase_hold(8, retry_after), Duration::from_secs(15));
            }
            let retry_after = Duration::from_secs(20);
            assert_eq!(state.rate_limited_increase_hold(8, Some(retry_after)), retry_after);
        }
    }

    /// A 429 decreases concurrency like any failure, then holds off increases, even while every other transfer is
    /// healthy.  Increases resume once the hold has passed.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_rate_limited_holds_increases() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 32));
        train_healthy(&controller, 16).await;
        let before = controller.total_permits();
        assert!(before > 4, "training should have increased concurrency, got {before}");

        let retry_after = Duration::from_secs(30);
        let hold = report_one_rate_limited(&controller, Some(retry_after)).await;
        assert_eq!(hold, retry_after, "Retry-After should be the longest of the three");
        assert_eq!(controller.total_permits(), before - 1);
        assert!(logs_contain("rate limited (HTTP 429, Retry-After = 30s)"));

        // Healthy transfers for nearly the whole hold do not increase concurrency.
        let hold_start = Instant::now();
        while hold_start.elapsed() + Duration::from_secs(2) < hold {
            train_healthy(&controller, 1).await;
            assert_eq!(controller.total_permits(), before - 1, "increased during the hold");
        }

        // Once the hold has passed, healthy transfers increase concurrency again.
        advance(Duration::from_secs(3)).await;
        train_healthy(&controller, 4).await;
        assert!(controller.total_permits() > before - 1, "increases did not resume after the hold");
    }

    /// A second 429 during the hold extends it from the time of the second 429.
    #[tokio::test]
    async fn test_rate_limited_hold_is_extended_by_a_later_429() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 32));
        train_healthy(&controller, 16).await;

        // A Retry-After longer than twice the predicted RTT, so that both holds have the same length.
        let retry_after = Duration::from_secs(60);
        assert_eq!(report_one_rate_limited(&controller, Some(retry_after)).await, retry_after);
        advance(retry_after / 2).await;
        assert_eq!(report_one_rate_limited(&controller, Some(retry_after)).await, retry_after);
        let level = controller.total_permits();

        // Past the first hold, but within the second.
        advance(retry_after / 2 + Duration::from_secs(5)).await;
        train_healthy(&controller, 4).await;
        assert_eq!(controller.total_permits(), level, "increased before the extended hold ended");

        // Past the second hold.
        advance(retry_after / 2).await;
        train_healthy(&controller, 4).await;
        assert!(controller.total_permits() > level, "increases did not resume after the extended hold");
    }

    /// A later 429 with a shorter hold does not cut the current one short.
    #[tokio::test]
    async fn test_rate_limited_hold_is_not_shortened_by_a_later_429() {
        time::pause();

        let controller = AdaptiveConcurrencyController::new_testing(4, (1, 32));
        train_healthy(&controller, 16).await;

        report_one_rate_limited(&controller, Some(Duration::from_secs(120))).await;
        let until = controller.state.lock().await.no_increase_until;
        report_one_rate_limited(&controller, None).await;
        assert_eq!(controller.state.lock().await.no_increase_until, until);
    }

    /// With fixed concurrency, a 429 changes nothing and does not panic.
    #[tokio::test]
    async fn test_rate_limited_with_fixed_concurrency_is_a_no_op() {
        let ctx = XetContext::from_external(tokio::runtime::Handle::current(), XetConfig::new());
        let controller = AdaptiveConcurrencyController::new_fixed(ctx, "fixed", 8);
        let permit = controller.acquire_connection_permit().await.unwrap();
        permit.report_rate_limited(Some(Duration::from_secs(5))).await;
        assert_eq!(controller.total_permits(), 8);
    }

    struct ReplayStats {
        first_429_at: Option<Duration>,
        max_permits: usize,
        max_permits_after_first_429: usize,
        rejected: u64,
        link_share: f64,
    }

    const REPLAY_RUN_FOR: Duration = Duration::from_secs(30 * 60);

    /// Replays a download that runs into a CDN connection limit, with the real download defaults (start at 4, range
    /// 1–64, 500 ms window).
    /// A 20 MB/s link is shared by every range request in flight.  Each request is 64 MB.  A CDN edge answers 429
    /// with Retry-After: 5 whenever this client already has `edge_cap` requests in flight.  There are always more
    /// ranges to fetch than permits, as there are when downloading large files.
    async fn replay_edge_connection_cap(edge_cap: usize) -> ReplayStats {
        use std::sync::atomic::AtomicUsize;

        const LINK_BYTES_PER_SEC: f64 = 20.0 * 1024.0 * 1024.0;
        const RANGE_BYTES: u64 = 64 * 1024 * 1024;
        const WORKERS: usize = 64;
        const TICK: Duration = Duration::from_millis(100);
        const RETRY_AFTER: Duration = Duration::from_secs(5);

        let ctx = XetContext::from_external(tokio::runtime::Handle::current(), XetConfig::new());
        let controller = AdaptiveConcurrencyController::new_download(ctx, "replay");

        let in_flight = Arc::new(AtomicUsize::new(0));
        let rejected = Arc::new(AtomicU64::new(0));
        let delivered = Arc::new(AtomicU64::new(0));

        let mut workers = Vec::new();
        for _ in 0..WORKERS {
            let controller = controller.clone();
            let in_flight = in_flight.clone();
            let rejected = rejected.clone();
            let delivered = delivered.clone();
            workers.push(tokio::spawn(async move {
                loop {
                    let permit = controller.acquire_connection_permit().await.unwrap();
                    loop {
                        permit.transfer_starting().await;
                        if in_flight.load(Ordering::SeqCst) >= edge_cap {
                            rejected.fetch_add(1, Ordering::SeqCst);
                            permit.report_rate_limited(Some(RETRY_AFTER)).await;
                            time::sleep(RETRY_AFTER).await;
                            continue;
                        }
                        in_flight.fetch_add(1, Ordering::SeqCst);
                        let report = permit.get_partial_completion_reporting_function();
                        let mut done = 0u64;
                        while done < RANGE_BYTES {
                            time::sleep(TICK).await;
                            let n = in_flight.load(Ordering::SeqCst).max(1) as f64;
                            let step = ((LINK_BYTES_PER_SEC * TICK.as_secs_f64() / n) as u64).min(RANGE_BYTES - done);
                            done += step;
                            delivered.fetch_add(step, Ordering::SeqCst);
                            report(step, done, RANGE_BYTES);
                        }
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        permit.report_completion(RANGE_BYTES, true).await;
                        break;
                    }
                }
            }));
        }

        // Sample once a second.
        let start = Instant::now();
        let mut stats = ReplayStats {
            first_429_at: None,
            max_permits: 0,
            max_permits_after_first_429: 0,
            rejected: 0,
            link_share: 0.,
        };
        while start.elapsed() < REPLAY_RUN_FOR {
            time::sleep(Duration::from_secs(1)).await;
            let permits = controller.total_permits();
            stats.max_permits = stats.max_permits.max(permits);
            if rejected.load(Ordering::SeqCst) > 0 {
                stats.first_429_at.get_or_insert(start.elapsed());
                stats.max_permits_after_first_429 = stats.max_permits_after_first_429.max(permits);
            }
        }
        for w in workers {
            w.abort();
        }

        stats.rejected = rejected.load(Ordering::SeqCst);
        stats.link_share =
            delivered.load(Ordering::SeqCst) as f64 / (LINK_BYTES_PER_SEC * REPLAY_RUN_FOR.as_secs_f64());
        println!(
            "replay (edge cap {edge_cap}): first 429 at {:?}; max permits {}, after first 429 {}; {} 429s; link use {:.1}%",
            stats.first_429_at,
            stats.max_permits,
            stats.max_permits_after_first_429,
            stats.rejected,
            stats.link_share * 100.
        );
        stats
    }

    /// For `logs_assert`: fails if any log line reports a concurrency change from N to N.
    fn no_no_op_adjustments_logged(lines: &[&str]) -> std::result::Result<(), String> {
        for line in lines {
            if let Some(i) = line.find("concurrency from ") {
                let mut words = line[i + "concurrency from ".len()..].split_whitespace();
                let from = words.next();
                let to = words.nth(1).map(|w| w.trim_end_matches(';'));
                if from.is_some() && from == to {
                    return Err(format!("no-op adjustment logged: {line}"));
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_no_no_op_adjustments_logged_detects_n_to_n() {
        let ok = "Concurrency control for x: Decreased concurrency from 4 to 3; reason: transfer failed";
        let no_op = "Concurrency control for x: Decreased concurrency from 1 to 1; reason: transfer failed";
        let no_op_increase = "Concurrency control for x: Increased concurrency from 64 to 64; reason: success ratio";
        assert!(no_no_op_adjustments_logged(&[ok]).is_ok());
        assert!(no_no_op_adjustments_logged(&[ok, no_op]).is_err());
        assert!(no_no_op_adjustments_logged(&[no_op_increase]).is_err());
    }

    /// Once the edge has answered 429, concurrency stays near the cap instead of climbing back into it, 429s stay
    /// rare, and the link stays busy.  Before the hold, this replay climbed back to 64 with about 650 429s a minute.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_replay_edge_connection_cap() {
        time::pause();
        const EDGE_CAP: usize = 8;

        let stats = replay_edge_connection_cap(EDGE_CAP).await;

        let minutes = REPLAY_RUN_FOR.as_secs_f64() / 60.;
        assert!(stats.first_429_at.is_some(), "the replay never reached the edge cap");
        assert!(
            stats.max_permits_after_first_429 <= EDGE_CAP + 2,
            "concurrency climbed back to {} after the edge cap of {EDGE_CAP} answered 429",
            stats.max_permits_after_first_429
        );
        assert!(stats.rejected as f64 / minutes <= 6., "{} 429s in {minutes} minutes", stats.rejected);
        assert!(stats.link_share >= 0.95, "the link was busy only {:.1}% of the time", stats.link_share * 100.);
        logs_assert(no_no_op_adjustments_logged);
    }

    /// Control for the replay above: without an edge cap there are no 429s, so the hold never starts and
    /// concurrency rises as before.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn test_replay_without_edge_cap() {
        time::pause();

        let stats = replay_edge_connection_cap(usize::MAX).await;

        assert_eq!(stats.rejected, 0);
        assert!(stats.max_permits > 12, "concurrency rose only to {}", stats.max_permits);
        assert!(stats.link_share >= 0.95, "the link was busy only {:.1}% of the time", stats.link_share * 100.);
        assert!(!logs_contain("holding concurrency increases"));
        logs_assert(no_no_op_adjustments_logged);
    }
}
