//! `MemoryConfig` defaults and validation (single definition in `agos-bot`).
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

/// Default hard timeout for one recall attempt (10 seconds).
pub const DEFAULT_RECALL_TIMEOUT_MS: u64 = 10_000;
/// Recommended shorter recall timeout tier (5 seconds).
pub const RECALL_TIMEOUT_RECOMMENDED_MS: u64 = 5_000;
/// Default number of recent messages in the recall task window.
pub const DEFAULT_RECALL_RECENT: usize = 6;
/// Default character budget for the recall task window anchor batch.
pub const DEFAULT_RECALL_WINDOW_CHARS: usize = 4_000;
/// Default maximum number of recalled items accepted in one result.
pub const DEFAULT_RECALL_MAX_ITEMS: usize = 8;

/// Reserved injected memory context line-budget field: 0 means no hard limit.
pub const DEFAULT_INJECT_MAX_LINES: usize = 0;
/// Reserved injected memory context single-line budget field: 0 means no hard limit.
pub const DEFAULT_INJECT_MAX_LINE_CHARS: usize = 0;

/// Default collector concurrency per Bot.
pub const DEFAULT_COLLECTOR_CONCURRENCY: usize = 1;
/// Default in-thread correction attempts after validation failure.
pub const DEFAULT_COLLECTOR_MAX_CORRECTIONS: u32 = 2;
/// Default maximum collector re-dispatch count before parking.
pub const DEFAULT_COLLECTOR_MAX_DISPATCH: u32 = 3;
/// Default collector retry base backoff in milliseconds.
pub const DEFAULT_COLLECTOR_BACKOFF_BASE_MS: u64 = 1_000;
/// Default collector retry maximum backoff in milliseconds.
pub const DEFAULT_COLLECTOR_BACKOFF_MAX_MS: u64 = 60_000;

/// Default tidy local-time window start hour (03:00).
pub const DEFAULT_TIDY_WINDOW_START_HOUR: u8 = 3;
/// Default tidy local-time window end hour (08:00).
pub const DEFAULT_TIDY_WINDOW_END_HOUR: u8 = 8;
/// Default offset from UTC for tidy local-time window evaluation (minutes).
pub const DEFAULT_TIDY_TIMEZONE_OFFSET_MINUTES: i32 = 0;
/// Default soft line target for a tidy page (prompt heuristic only).
pub const DEFAULT_TIDY_PAGE_SOFT_LINES: usize = 120;
/// Default soft line target for a tidy shard (prompt heuristic only).
pub const DEFAULT_TIDY_SHARD_SOFT_LINES: usize = 200;
/// Hard mechanical shard byte threshold (256 KiB).
pub const DEFAULT_SHARD_HARD_BYTES: usize = 256 * 1024;
/// Hard mechanical shard line threshold.
pub const DEFAULT_SHARD_HARD_LINES: usize = 2_000;
/// Default maximum detailed change entries in a `MemoryChangeBlock`.
pub const DEFAULT_CHANGE_BLOCK_DETAIL_MAX_ENTRIES: usize = 32;
/// Default maximum logical pages in a `MemoryChangeBlock` files tier.
pub const DEFAULT_CHANGE_BLOCK_FILE_LIST_MAX_PAGES: usize = 32;
/// Default maximum rendered bytes of a `MemoryChangeBlock`.
pub const DEFAULT_CHANGE_BLOCK_MAX_BYTES: usize = 8_192;
/// Default maximum characters of one change summary.
pub const DEFAULT_CHANGE_BLOCK_SUMMARY_MAX_CHARS: usize = 160;

/// Configuration for the memory subsystem.
///
/// Defaults and validation live only in `agos-bot`; servers and tests
/// construct and validate the same structure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryConfig {
    /// Hard timeout for a recall attempt in milliseconds.
    pub recall_timeout_ms: u64,
    /// Recent message count for the recall task window.
    pub recall_recent: usize,
    /// Character budget for the recall anchor batch.
    pub recall_window_chars: usize,
    /// Maximum recalled items accepted from one recall result.
    pub recall_max_items: usize,
    /// Reserved line-budget field for future injection limiting; must be 0
    /// in v0 (the current renderer injects full active entries with no cap).
    pub inject_max_lines: usize,
    /// Reserved single-line budget field for future injection limiting; must
    /// be 0 in v0 (the current renderer injects full active entries with no cap).
    pub inject_max_line_chars: usize,
    /// Collector concurrency per Bot (must be 1 in v0).
    pub collector_concurrency: usize,
    /// Maximum in-thread collector correction attempts.
    pub collector_max_corrections: u32,
    /// Maximum collector re-dispatch attempts before parking.
    pub collector_max_dispatch: u32,
    /// Collector retry base backoff in milliseconds.
    pub collector_backoff_base_ms: u64,
    /// Collector retry maximum backoff in milliseconds.
    pub collector_backoff_max_ms: u64,
    /// Tidy window start hour in local time (inclusive).
    pub tidy_window_start_hour: u8,
    /// Tidy window end hour in local time (exclusive).
    pub tidy_window_end_hour: u8,
    /// Offset in minutes added to UTC to obtain tidy local time.
    pub tidy_timezone_offset_minutes: i32,
    /// Soft page line target (prompt heuristic).
    pub tidy_page_soft_lines: usize,
    /// Soft shard line target (prompt heuristic).
    pub tidy_shard_soft_lines: usize,
    /// Mechanical shard hard byte threshold.
    pub shard_hard_bytes: usize,
    /// Mechanical shard hard line threshold.
    pub shard_hard_lines: usize,
    /// Maximum detailed entries in a `MemoryChangeBlock`.
    pub change_block_detail_max_entries: usize,
    /// Maximum logical pages in a `MemoryChangeBlock` files tier.
    pub change_block_file_list_max_pages: usize,
    /// Maximum rendered bytes of one `MemoryChangeBlock`.
    pub change_block_max_bytes: usize,
    /// Maximum characters of one change summary.
    pub change_block_summary_max_chars: usize,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            recall_timeout_ms: DEFAULT_RECALL_TIMEOUT_MS,
            recall_recent: DEFAULT_RECALL_RECENT,
            recall_window_chars: DEFAULT_RECALL_WINDOW_CHARS,
            recall_max_items: DEFAULT_RECALL_MAX_ITEMS,
            inject_max_lines: DEFAULT_INJECT_MAX_LINES,
            inject_max_line_chars: DEFAULT_INJECT_MAX_LINE_CHARS,
            collector_concurrency: DEFAULT_COLLECTOR_CONCURRENCY,
            collector_max_corrections: DEFAULT_COLLECTOR_MAX_CORRECTIONS,
            collector_max_dispatch: DEFAULT_COLLECTOR_MAX_DISPATCH,
            collector_backoff_base_ms: DEFAULT_COLLECTOR_BACKOFF_BASE_MS,
            collector_backoff_max_ms: DEFAULT_COLLECTOR_BACKOFF_MAX_MS,
            tidy_window_start_hour: DEFAULT_TIDY_WINDOW_START_HOUR,
            tidy_window_end_hour: DEFAULT_TIDY_WINDOW_END_HOUR,
            tidy_timezone_offset_minutes: DEFAULT_TIDY_TIMEZONE_OFFSET_MINUTES,
            tidy_page_soft_lines: DEFAULT_TIDY_PAGE_SOFT_LINES,
            tidy_shard_soft_lines: DEFAULT_TIDY_SHARD_SOFT_LINES,
            shard_hard_bytes: DEFAULT_SHARD_HARD_BYTES,
            shard_hard_lines: DEFAULT_SHARD_HARD_LINES,
            change_block_detail_max_entries: DEFAULT_CHANGE_BLOCK_DETAIL_MAX_ENTRIES,
            change_block_file_list_max_pages: DEFAULT_CHANGE_BLOCK_FILE_LIST_MAX_PAGES,
            change_block_max_bytes: DEFAULT_CHANGE_BLOCK_MAX_BYTES,
            change_block_summary_max_chars: DEFAULT_CHANGE_BLOCK_SUMMARY_MAX_CHARS,
        }
    }
}

/// Validation failure for [`MemoryConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryConfigError {
    /// Human-readable validation message.
    pub message: String,
}

impl std::fmt::Display for MemoryConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for MemoryConfigError {}

impl MemoryConfig {
    /// Validate configuration bounds.
    pub fn validate(&self) -> Result<(), MemoryConfigError> {
        let fail = |message: &str| {
            Err(MemoryConfigError {
                message: message.to_owned(),
            })
        };
        if self.recall_timeout_ms == 0 {
            return fail("recall_timeout_ms must be positive");
        }
        if self.recall_recent == 0 {
            return fail("recall_recent must be positive");
        }
        if self.recall_window_chars == 0 {
            return fail("recall_window_chars must be positive");
        }
        if self.recall_max_items == 0 || self.recall_max_items > DEFAULT_RECALL_MAX_ITEMS {
            return fail("recall_max_items must be within 1..=8");
        }
        if self.inject_max_lines != 0 || self.inject_max_line_chars != 0 {
            return fail("inject budget fields are reserved and must be 0 (no hard limit)");
        }
        if self.collector_concurrency != 1 {
            return fail("collector_concurrency must be 1 in v0");
        }
        if self.collector_max_corrections > DEFAULT_COLLECTOR_MAX_CORRECTIONS {
            return fail("collector_max_corrections must be <= 2");
        }
        if self.collector_max_dispatch == 0
            || self.collector_max_dispatch > DEFAULT_COLLECTOR_MAX_DISPATCH
        {
            return fail("collector_max_dispatch must be within 1..=3");
        }
        if self.collector_backoff_base_ms == 0
            || self.collector_backoff_max_ms < self.collector_backoff_base_ms
        {
            return fail("collector backoff bounds are invalid");
        }
        if self.tidy_window_start_hour > 23 || self.tidy_window_end_hour > 24 {
            return fail("tidy window hours are out of range");
        }
        if self.tidy_window_start_hour >= self.tidy_window_end_hour {
            return fail("tidy window start must be before end");
        }
        if !(-12 * 60..=14 * 60).contains(&self.tidy_timezone_offset_minutes) {
            return fail("tidy timezone offset minutes must be within -720..=840");
        }
        if self.tidy_page_soft_lines == 0 || self.tidy_shard_soft_lines == 0 {
            return fail("tidy soft line targets must be positive");
        }
        if self.shard_hard_bytes == 0 || self.shard_hard_lines == 0 {
            return fail("shard hard thresholds must be positive");
        }
        if self.change_block_detail_max_entries == 0
            || self.change_block_file_list_max_pages == 0
            || self.change_block_max_bytes == 0
            || self.change_block_summary_max_chars == 0
        {
            return fail("change block thresholds must be positive");
        }
        Ok(())
    }
}

/// Convenience alias matching the canonical `render_context` signature.
pub type Config = MemoryConfig;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_validation_match_docs() {
        let config = MemoryConfig::default();
        assert_eq!(config.recall_timeout_ms, 10_000);
        assert_eq!(config.inject_max_lines, 0);
        assert_eq!(config.inject_max_line_chars, 0);
        assert_eq!(config.collector_concurrency, 1);
        assert_eq!(config.tidy_window_start_hour, 3);
        assert_eq!(config.tidy_window_end_hour, 8);
        assert_eq!(config.change_block_detail_max_entries, 32);
        assert_eq!(config.change_block_file_list_max_pages, 32);
        assert_eq!(config.change_block_max_bytes, 8_192);
        assert_eq!(config.change_block_summary_max_chars, 160);
        assert!(config.validate().is_ok());

        let mut bad = config.clone();
        bad.collector_concurrency = 2;
        assert!(bad.validate().is_err());
        let mut bad = config.clone();
        bad.recall_max_items = 9;
        assert!(bad.validate().is_err());
        let mut bad = config.clone();
        bad.inject_max_lines = 1;
        assert!(bad.validate().is_err());
        let mut bad = config.clone();
        bad.tidy_window_end_hour = 2;
        assert!(bad.validate().is_err());
        for field in ["detail", "pages", "bytes", "summary"] {
            let mut bad = config.clone();
            match field {
                "detail" => bad.change_block_detail_max_entries = 0,
                "pages" => bad.change_block_file_list_max_pages = 0,
                "bytes" => bad.change_block_max_bytes = 0,
                _ => bad.change_block_summary_max_chars = 0,
            }
            assert!(bad.validate().is_err(), "{field}");
        }
    }
}
