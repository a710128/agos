//! Scheduler configuration, model pool matching, and deterministic retry backoff.
//!
//! Spec: docs/architecture/scheduler.md, docs/architecture/models.md

use std::collections::BTreeSet;

use agos_domain::TurnId;

use crate::error::SchedulerError;

/// Scheduler policy configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct SchedulerConfig {
    /// Global model-request concurrency limit; `0` means unlimited.
    pub max_concurrent_requests: usize,
    /// Maximum number of Ready + QueuedForSlot turns; excludes RetryWait.
    pub max_queued_turns: usize,
    /// Ordered model-pool rules; first matching rule is the request's single pool.
    pub model_pools: Vec<ModelPoolConfig>,
    /// Retry backoff policy used by the in-memory retry-wait queue.
    pub retry: RetryPolicy,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 0,
            max_queued_turns: 1024,
            model_pools: Vec::new(),
            retry: RetryPolicy::default(),
        }
    }
}

impl SchedulerConfig {
    /// Validate pool names/patterns and retry policy limits.
    pub fn validate(&self) -> Result<(), SchedulerError> {
        self.retry.validate()?;
        let mut names = BTreeSet::new();
        for pool in &self.model_pools {
            if pool.name.trim().is_empty() {
                return Err(SchedulerError::InvalidConfig(
                    "model pool name must not be empty".to_owned(),
                ));
            }
            if !names.insert(pool.name.as_str()) {
                return Err(SchedulerError::InvalidConfig(format!(
                    "duplicate model pool name: {}",
                    pool.name
                )));
            }
            if pool.driver.trim().is_empty() {
                return Err(SchedulerError::InvalidConfig(format!(
                    "model pool {} driver pattern must not be empty",
                    pool.name
                )));
            }
            if pool.model.trim().is_empty() {
                return Err(SchedulerError::InvalidConfig(format!(
                    "model pool {} model pattern must not be empty",
                    pool.name
                )));
            }
        }
        Ok(())
    }
}

/// One ordered model-pool rule matched against `(driver, model)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelPoolConfig {
    /// Unique non-empty pool name used in metrics.
    pub name: String,
    /// Literal or `*`-wildcard driver pattern (whole-string match).
    pub driver: String,
    /// Literal or `*`-wildcard model pattern (whole-string match).
    pub model: String,
    /// Pool model-request concurrency limit; `0` means unlimited.
    pub max_concurrent_requests: usize,
}

impl ModelPoolConfig {
    /// Construct a model pool rule.
    pub fn new(
        name: impl Into<String>,
        driver: impl Into<String>,
        model: impl Into<String>,
        max_concurrent_requests: usize,
    ) -> Self {
        Self {
            name: name.into(),
            driver: driver.into(),
            model: model.into(),
            max_concurrent_requests,
        }
    }
}

/// Configurable retry counts and deterministic backoff parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// Maximum retries after the first request; negative means unlimited.
    pub max_retry_attempts: i64,
    /// Maximum retries for timeout-class errors; negative means unlimited.
    pub max_timeout_retries: i64,
    /// Base delay before the first retry in milliseconds.
    pub initial_delay_ms: u64,
    /// Exponential backoff multiplier (`>= 1`).
    pub backoff_multiplier: u64,
    /// Upper bound for the base delay in milliseconds (`>= 1`).
    pub max_delay_ms: u64,
    /// Deterministic jitter fraction in `0.0..=1.0`.
    pub jitter_fraction: f64,
    /// Clamp for a driver-provided `Retry-After` floor in milliseconds.
    pub retry_after_max_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retry_attempts: -1,
            max_timeout_retries: -1,
            initial_delay_ms: 2000,
            backoff_multiplier: 2,
            max_delay_ms: 10_000,
            jitter_fraction: 0.20,
            retry_after_max_ms: 900_000,
        }
    }
}

impl RetryPolicy {
    /// Validate the retry policy invariants.
    pub fn validate(&self) -> Result<(), SchedulerError> {
        if self.backoff_multiplier < 1 {
            return Err(SchedulerError::InvalidConfig(
                "retry.backoff_multiplier must be >= 1".to_owned(),
            ));
        }
        if self.max_delay_ms < 1 {
            return Err(SchedulerError::InvalidConfig(
                "retry.max_delay_ms must be >= 1".to_owned(),
            ));
        }
        if !self.jitter_fraction.is_finite() || !(0.0..=1.0).contains(&self.jitter_fraction) {
            return Err(SchedulerError::InvalidConfig(
                "retry.jitter_fraction must be in 0.0..=1.0".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Return the first pool index matching `(driver, model)`.
pub(crate) fn match_pool_index(
    pools: &[ModelPoolConfig],
    driver: &str,
    model: &str,
) -> Option<usize> {
    pools.iter().position(|pool| {
        pattern_matches(&pool.driver, driver) && pattern_matches(&pool.model, model)
    })
}

/// Whole-string wildcard match where `*` matches any sequence of characters.
pub(crate) fn pattern_matches(pattern: &str, value: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let value: Vec<char> = value.chars().collect();
    let (mut p, mut v) = (0_usize, 0_usize);
    let mut star: Option<usize> = None;
    let mut star_v = 0_usize;
    while v < value.len() {
        if p < pattern.len() && pattern[p] == value[v] {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some(p);
            p += 1;
            star_v = v;
        } else if let Some(star_index) = star {
            p = star_index + 1;
            star_v += 1;
            v = star_v;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

/// Whether the next retry after this failure would exhaust the configured budget.
pub(crate) fn retry_exhausted(
    policy: &RetryPolicy,
    attempt_count: u32,
    timeout_attempt_count: u32,
    is_timeout: bool,
) -> bool {
    if policy.max_retry_attempts >= 0 && i64::from(attempt_count) > policy.max_retry_attempts {
        return true;
    }
    if is_timeout
        && policy.max_timeout_retries >= 0
        && i64::from(timeout_attempt_count) > policy.max_timeout_retries
    {
        return true;
    }
    false
}

/// Deterministic unit value in `[0, 1)` derived from `(turn_id, attempt)`.
fn deterministic_jitter_unit(turn_id: &TurnId, attempt: u32) -> f64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in turn_id.as_str().as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    for byte in attempt.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let top53 = hash >> 11;
    (top53 as f64) / ((1_u64 << 53) as f64)
}

/// Compute the deterministic retry delay for a failed attempt.
///
/// `attempt_count` is the 1-based attempt number of the failed request.
pub(crate) fn retry_delay_ms(
    policy: &RetryPolicy,
    turn_id: &TurnId,
    attempt_count: u32,
    retry_after_ms: Option<u64>,
) -> u64 {
    let r = attempt_count.max(1);
    let max_delay = policy.max_delay_ms as u128;
    let multiplier = policy.backoff_multiplier as u128;
    let mut base = policy.initial_delay_ms as u128;
    let mut remaining = u64::from(r - 1);
    while remaining > 0 && base < max_delay && multiplier > 1 {
        base = base.saturating_mul(multiplier).min(max_delay);
        remaining -= 1;
    }
    let base_ms = base.min(max_delay) as u64;

    let u = deterministic_jitter_unit(turn_id, r);
    let jitter = policy.jitter_fraction;
    let factor = (1.0 - jitter) + 2.0 * jitter * u;
    let scaled = (base_ms as f64) * factor;
    let jittered = if scaled <= 0.0 {
        0
    } else if scaled >= u64::MAX as f64 {
        u64::MAX
    } else {
        scaled.ceil() as u64
    };

    let retry_after_floor = retry_after_ms.map_or(0, |ms| ms.min(policy.retry_after_max_ms));
    jittered.max(retry_after_floor)
}
