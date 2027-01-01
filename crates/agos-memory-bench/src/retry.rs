//! Runner-side explicit retries for live eval model calls.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/models.md, bench/memory/README.md
//!
//! `agos-model-rig` does not retry provider calls; the product kernel owns its
//! own retry policy. The benchmark runner disables kernel retries for its
//! isolated cases and retries only the live eval call here, bounded by
//! [`RetryPolicy`], so retries are visible in reports and never consumed as
//! tool steps or repeated tool side effects.

use std::sync::Arc;
use std::time::Duration;

use agos_model::{CancellationToken, ModelError, ModelErrorKind};
use serde::Serialize;

/// Named retry-policy defaults shared by the CLI and the runner.
pub const DEFAULT_MAX_RETRIES: u32 = 6;
/// Base delay before the first retry in milliseconds.
pub const DEFAULT_RETRY_BASE_MS: u64 = 1_000;
/// Upper bound for the exponential backoff delay in milliseconds.
pub const DEFAULT_RETRY_MAX_DELAY_MS: u64 = 30_000;
/// Upper bound for honoring a provider `Retry-After` hint in milliseconds.
pub const DEFAULT_RETRY_MAX_AFTER_MS: u64 = 30_000;
/// Jitter fraction applied to the exponential backoff base delay.
pub const DEFAULT_RETRY_JITTER_FRACTION: f64 = 0.20;

/// Injectable sleep primitive so tests can record or skip retry delays.
pub trait RetrySleeper: Send + Sync {
    /// Wait for `duration` before the next attempt.
    fn sleep(&self, duration: Duration);

    /// Wait for `duration` while observing cancellation. Defaults to one
    /// `sleep` call so recording test sleepers keep exact delay sequences.
    fn sleep_cancellable(&self, duration: Duration, cancellation: &CancellationToken) {
        if !cancellation.is_cancelled() {
            self.sleep(duration);
        }
    }
}

/// Default sleeper that blocks the per-case eval thread cooperatively.
pub struct ThreadSleeper;

impl RetrySleeper for ThreadSleeper {
    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }

    fn sleep_cancellable(&self, duration: Duration, cancellation: &CancellationToken) {
        let mut remaining = duration;
        while !remaining.is_zero() {
            if cancellation.is_cancelled() {
                return;
            }
            let step = remaining.min(Duration::from_millis(10));
            std::thread::sleep(step);
            remaining = remaining.saturating_sub(step);
        }
    }
}

/// Bounded exponential-backoff retry configuration for one live eval call.
#[derive(Clone)]
pub struct RetryPolicy {
    /// Maximum retries after the first attempt; `0` disables retries.
    pub max_retries: u32,
    /// Base delay before the first retry in milliseconds.
    pub base_delay_ms: u64,
    /// Upper bound for the exponential backoff base delay in milliseconds.
    pub max_delay_ms: u64,
    /// Upper bound for honoring a provider `Retry-After` hint in milliseconds.
    pub max_retry_after_ms: u64,
    /// Jitter fraction in `0.0..=1.0` applied around the backoff base.
    pub jitter_fraction: f64,
    /// Injected sleeper used between attempts.
    pub sleeper: Arc<dyn RetrySleeper>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            base_delay_ms: DEFAULT_RETRY_BASE_MS,
            max_delay_ms: DEFAULT_RETRY_MAX_DELAY_MS,
            max_retry_after_ms: DEFAULT_RETRY_MAX_AFTER_MS,
            jitter_fraction: DEFAULT_RETRY_JITTER_FRACTION,
            sleeper: Arc::new(ThreadSleeper),
        }
    }
}

impl RetryPolicy {
    /// Compute the delay after `failed_attempt` (1-based) failed.
    pub fn delay_ms(
        &self,
        failed_attempt: u32,
        jitter_seed: u64,
        retry_after_ms: Option<u64>,
    ) -> u64 {
        let exponent = failed_attempt.saturating_sub(1).min(32);
        let max_delay = self.max_delay_ms as u128;
        let multiplier = 2_u128.pow(exponent);
        let base = (self.base_delay_ms as u128)
            .saturating_mul(multiplier)
            .min(max_delay) as u64;
        let unit = deterministic_unit(jitter_seed, failed_attempt);
        let jitter = self.jitter_fraction.clamp(0.0, 1.0);
        let factor = (1.0 - jitter) + 2.0 * jitter * unit;
        let scaled = (base as f64) * factor;
        let jittered = if scaled <= 0.0 {
            0
        } else if scaled >= u64::MAX as f64 {
            u64::MAX
        } else {
            scaled.ceil() as u64
        };
        let retry_after_floor = retry_after_ms
            .map(|ms| ms.min(self.max_retry_after_ms))
            .unwrap_or(0);
        jittered.max(retry_after_floor)
    }
}

fn deterministic_unit(seed: u64, attempt: u32) -> f64 {
    let mut x = seed
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(u64::from(attempt).wrapping_mul(0xbf58_476d_1ce4_e5b9));
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    ((x >> 11) as f64) / ((1_u64 << 53) as f64)
}

/// Whether a model error is safe to retry by resending the model call.
///
/// Retries HTTP 408/429/5xx, timeouts, transient transport/network errors and
/// errors the driver marked retryable. Never retries cancellation, other
/// 4xx client errors, context overflow, or unknown unclassified errors.
pub fn is_retryable_error(error: &ModelError) -> bool {
    if error.kind() == ModelErrorKind::Cancelled {
        return false;
    }
    if matches!(
        error.agos_code(),
        Some("cancelled" | "context_overflow" | "invalid_request" | "auth_failed")
    ) {
        return false;
    }
    if let Some(status) = error.http_status() {
        if status == 408 || status == 429 || (500..=599).contains(&status) {
            return true;
        }
        if (400..=499).contains(&status) {
            return false;
        }
    }
    if error.is_timeout() {
        return true;
    }
    if matches!(
        error.agos_code(),
        Some(
            "timeout"
                | "rate_limited"
                | "provider_unavailable"
                | "network_error"
                | "transport_error"
                | "stream_truncated"
        )
    ) {
        return true;
    }
    error.retryable()
}

/// One failed live eval model attempt, retained for report observability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetryAttemptRecord {
    /// 1-based logical live eval model call index in the case.
    pub call_index: u32,
    /// 1-based attempt number within this logical call.
    pub attempt: u32,
    /// Coarse model error kind (`failed`, `driver`, `cancelled`).
    pub kind: String,
    /// Provider/driver error message (key-redacted by report writing).
    pub message: String,
    /// Machine-readable Agos/provider error code when present.
    pub agos_code: Option<String>,
    /// HTTP status when the failure carried one.
    pub http_status: Option<u16>,
    /// Provider-specific machine code when present.
    pub provider_code: Option<String>,
    /// Original driver retryability classification.
    pub retryable: bool,
    /// Provider retry-after hint in milliseconds when present.
    pub retry_after_ms: Option<u64>,
    /// Whether the error was timeout-class.
    pub timeout: bool,
    /// Whether the failure was HTTP 429 or had `agos_code=rate_limited`.
    pub rate_limited: bool,
    /// Whether the failure was a transport/network-class error
    /// (`network_error`, `transport_error`, or `stream_truncated`).
    pub network_error: bool,
    /// Whether another attempt was scheduled after this failure.
    pub retried: bool,
    /// Delay in milliseconds before the next attempt when retried.
    pub retry_delay_ms: Option<u64>,
}

impl RetryAttemptRecord {
    /// Build a record from a failed attempt's error and retry decision.
    pub fn from_error(
        error: &ModelError,
        call_index: u32,
        attempt: u32,
        retried: bool,
        retry_delay_ms: Option<u64>,
    ) -> Self {
        let http_status = error.http_status();
        let agos_code = error.agos_code();
        let rate_limited = http_status == Some(429) || matches!(agos_code, Some("rate_limited"));
        let network_error = matches!(
            agos_code,
            Some("network_error" | "transport_error" | "stream_truncated")
        );
        Self {
            call_index,
            attempt,
            kind: error.kind().to_string(),
            message: error.message().to_owned(),
            agos_code: agos_code.map(str::to_owned),
            http_status,
            provider_code: error.provider_code().map(str::to_owned),
            retryable: error.retryable(),
            retry_after_ms: error.retry_after_ms(),
            timeout: error.is_timeout(),
            rate_limited,
            network_error,
            retried,
            retry_delay_ms,
        }
    }
}

/// Report-friendly snapshot of a terminal live eval model error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelErrorInfo {
    /// Coarse model error kind (`failed`, `driver`, `cancelled`).
    pub kind: String,
    /// Provider/driver error message (key-redacted by report writing).
    pub message: String,
    /// Machine-readable Agos/provider error code when present.
    pub agos_code: Option<String>,
    /// HTTP status when the failure carried one.
    pub http_status: Option<u16>,
    /// Provider-specific machine code when present.
    pub provider_code: Option<String>,
    /// Original driver retryability classification.
    pub retryable: bool,
    /// Provider retry-after hint in milliseconds when present.
    pub retry_after_ms: Option<u64>,
    /// Whether the error was timeout-class.
    pub timeout: bool,
    /// Internal provider diagnostic detail when present.
    pub diagnostic: Option<String>,
    /// Number of attempts made for the failing model call.
    pub attempts: u32,
    /// Whether the retry budget was exhausted (including `--max-retries 0`).
    pub retry_exhausted: bool,
}

impl ModelErrorInfo {
    /// Build a snapshot from a terminal provider error and attempt count.
    pub fn from_error(error: &ModelError, attempts: u32, retry_exhausted: bool) -> Self {
        Self {
            kind: error.kind().to_string(),
            message: error.message().to_owned(),
            agos_code: error.agos_code().map(str::to_owned),
            http_status: error.http_status(),
            provider_code: error.provider_code().map(str::to_owned),
            retryable: error.retryable(),
            retry_after_ms: error.retry_after_ms(),
            timeout: error.is_timeout(),
            diagnostic: error.diagnostic().map(str::to_owned),
            attempts,
            retry_exhausted,
        }
    }

    /// One-line metadata summary used in report errors/logs.
    pub fn summary(&self) -> String {
        format!(
            "attempts={}, http_status={:?}, agos_code={:?}, provider_code={:?}, retryable={}, retry_after_ms={:?}, timeout={}, retry_exhausted={}, message={:?}",
            self.attempts,
            self.http_status,
            self.agos_code,
            self.provider_code,
            self.retryable,
            self.retry_after_ms,
            self.timeout,
            self.retry_exhausted,
            self.message,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_classification_retries_transient_but_not_client_or_cancel_errors() {
        let rate_limited = ModelError::failed("slow down")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1500));
        assert!(is_retryable_error(&rate_limited));
        let server = ModelError::failed("unavailable")
            .with_agos_code("provider_unavailable")
            .with_http_status(Some(503))
            .with_retryable(true);
        assert!(is_retryable_error(&server));
        let timeout = ModelError::failed("timeout")
            .with_agos_code("timeout")
            .with_retryable(true)
            .with_timeout(true);
        assert!(is_retryable_error(&timeout));
        let invalid = ModelError::failed("bad request")
            .with_agos_code("invalid_request")
            .with_http_status(Some(400))
            .with_retryable(false);
        assert!(!is_retryable_error(&invalid));
        let auth = ModelError::failed("denied")
            .with_agos_code("auth_failed")
            .with_http_status(Some(401))
            .with_retryable(false);
        assert!(!is_retryable_error(&auth));
        let overflow = ModelError::failed("too long")
            .with_agos_code("context_overflow")
            .with_retryable(false);
        assert!(!is_retryable_error(&overflow));
        assert!(!is_retryable_error(&ModelError::cancelled()));
        let mislabeled = ModelError::failed("bad request")
            .with_http_status(Some(400))
            .with_retryable(true);
        assert!(!is_retryable_error(&mislabeled));
        assert!(!is_retryable_error(&ModelError::failed("unknown")));
    }

    #[test]
    fn backoff_respects_retry_after_and_caps() {
        let policy = RetryPolicy {
            max_retries: 3,
            base_delay_ms: 100,
            max_delay_ms: 500,
            max_retry_after_ms: 1_000,
            jitter_fraction: 0.0,
            sleeper: Arc::new(ThreadSleeper),
        };
        assert_eq!(policy.delay_ms(1, 7, None), 100);
        assert_eq!(policy.delay_ms(2, 7, None), 200);
        assert_eq!(policy.delay_ms(3, 7, None), 400);
        assert_eq!(policy.delay_ms(4, 7, None), 500);
        assert_eq!(policy.delay_ms(1, 7, Some(750)), 750);
        assert_eq!(policy.delay_ms(1, 7, Some(5_000)), 1_000);
        let zero = RetryPolicy {
            base_delay_ms: 0,
            max_delay_ms: 0,
            ..policy
        };
        assert_eq!(zero.delay_ms(1, 7, None), 0);
    }

    #[test]
    fn default_retry_budget_spans_rate_limit_window() {
        assert_eq!(DEFAULT_MAX_RETRIES, 6);
        assert_eq!(DEFAULT_RETRY_MAX_DELAY_MS, 30_000);
        assert_eq!(DEFAULT_MAX_RETRIES.saturating_add(1), 7);
        let nominal = RetryPolicy {
            jitter_fraction: 0.0,
            ..RetryPolicy::default()
        };
        let delays: Vec<u64> = (1..=6)
            .map(|attempt| nominal.delay_ms(attempt, 7, Some(1_000)))
            .collect();
        assert_eq!(delays, vec![1_000, 2_000, 4_000, 8_000, 16_000, 30_000]);
        assert_eq!(delays.iter().sum::<u64>(), 61_000);
        let jittered = RetryPolicy::default();
        let jittered_delays: Vec<u64> = (1..=6)
            .map(|attempt| jittered.delay_ms(attempt, 42, Some(1_000)))
            .collect();
        for (delay, base) in jittered_delays
            .iter()
            .zip([1_000_u64, 2_000, 4_000, 8_000, 16_000, 30_000])
        {
            assert!(*delay >= base * 4 / 5, "delay={delay} base={base}");
            assert!(*delay <= base * 6 / 5, "delay={delay} base={base}");
        }
        let jittered_total: u64 = jittered_delays.iter().sum();
        assert!((48_800..=73_200).contains(&jittered_total));
    }

    #[test]
    fn retry_attempt_record_flags_rate_limit_network_and_retry_decision() {
        let rate_limited = ModelError::failed("slow down")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1500));
        let record = RetryAttemptRecord::from_error(&rate_limited, 2, 1, true, Some(1500));
        assert_eq!(record.call_index, 2);
        assert_eq!(record.attempt, 1);
        assert_eq!(record.kind, "failed");
        assert_eq!(record.http_status, Some(429));
        assert!(record.rate_limited);
        assert!(!record.network_error);
        assert!(record.retried);
        assert_eq!(record.retry_delay_ms, Some(1500));
        let transport = ModelError::failed("connection reset")
            .with_agos_code("network_error")
            .with_retryable(true);
        let record = RetryAttemptRecord::from_error(&transport, 1, 2, false, None);
        assert!(record.network_error);
        assert!(!record.retried);
    }
}
