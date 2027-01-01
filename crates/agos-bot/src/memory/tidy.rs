//! Tidy window/catch-up eligibility and state interfaces (execution lands next slice).
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::config::MemoryConfig;
use crate::memory::queue::civil_date_from_unix_ms;
use crate::memory::state::{TidyRun, TidyState, TidyUnit};
use agos_domain::BotId;
use agos_thread::TaskBudgets;

/// Maximum tool steps for one tidy unit task.
pub const TIDY_MAX_TOOL_STEPS: u32 = 8;
/// Maximum model calls for one tidy unit task.
pub const TIDY_MAX_MODEL_CALLS: u32 = 16;

/// One deferred tidy request handed from the scheduler to the next slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TidyRequest {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Local date the run started (`YYYY-MM-DD` in injected time).
    pub started_date: String,
    /// Next unit position, when resuming a run.
    pub next_unit: Option<TidyUnit>,
}

/// Compute the hour of day (0..=23) for an injected timestamp (UTC-based).
pub fn hour_of_day_ms(ms: u64) -> u8 {
    ((ms / 3_600_000) % 24) as u8
}

/// Whether the injected timestamp lies inside the configured tidy window.
pub fn in_tidy_window(ms: u64, config: &MemoryConfig) -> bool {
    let hour = hour_of_day_ms(ms);
    hour >= config.tidy_window_start_hour && hour < config.tidy_window_end_hour
}

/// Whether a tidy run should be considered for one Bot.
///
/// A run is eligible when the Bot is idle and either an in-flight run exists
/// or the watermark is behind yesterday. Idle catch-up is not limited to the
/// local time window; the window helper remains available for the executor in
/// the next slice.
pub fn tidy_due(ms: u64, config: &MemoryConfig, state: &TidyState, bot_idle: bool) -> bool {
    let _ = (ms, config);
    if !bot_idle {
        return false;
    }
    if state.run.is_some() {
        return true;
    }
    let today = civil_date_from_unix_ms(ms);
    let yesterday = previous_date(&today).unwrap_or(today);
    match &state.watermark {
        Some(value) => value.as_str() < yesterday.as_str(),
        None => true,
    }
}

fn previous_date(date: &str) -> Option<String> {
    let mut parts = date.split('-');
    let year: i64 = parts.next()?.parse().ok()?;
    let month: i64 = parts.next()?.parse().ok()?;
    let day: i64 = parts.next()?.parse().ok()?;
    let mut y = year;
    let mut m = month;
    let mut d = day - 1;
    if d < 1 {
        m -= 1;
        if m < 1 {
            m = 12;
            y -= 1;
        }
        d = days_in_month(y, m);
    }
    Some(format!("{y:04}-{m:02}-{d:02}"))
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        _ => 30,
    }
}

/// Next day boundary timestamp in milliseconds (UTC) after `ms`.
pub fn next_day_start_ms(ms: u64) -> u64 {
    (ms / 86_400_000 + 1) * 86_400_000
}

/// Task budgets reserved for one tidy unit task.
pub fn tidy_budgets() -> TaskBudgets {
    TaskBudgets {
        max_tool_steps: Some(TIDY_MAX_TOOL_STEPS),
        max_model_calls: Some(TIDY_MAX_MODEL_CALLS),
        deadline_ms: None,
    }
}

/// Build a fresh tidy run position for a started date.
pub fn new_run(started_date: &str, next_unit: Option<TidyUnit>) -> TidyRun {
    TidyRun {
        started_date: started_date.to_owned(),
        next_unit,
    }
}
