//! Scheduler configuration and model pool rules.
//!
//! Spec: docs/architecture/scheduler.md

/// Default maximum number of queued turns in `Ready` + `QueuedForSlot`.
pub const DEFAULT_MAX_QUEUED_TURNS: usize = 1024;

/// Default Bot priority (0 highest, 255 lowest).
pub const DEFAULT_BOT_PRIORITY: u8 = 128;

/// One ordered model pool rule matching `(driver, model)` patterns.
///
/// Each pattern is either a literal or a whole-string glob using `*`.
/// A `limit` of `0` means unlimited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelPoolSpec {
    /// Driver name pattern.
    pub driver: String,
    /// Model name pattern.
    pub model: String,
    /// Concurrent slot limit; `0` means unlimited.
    pub limit: usize,
}

impl ModelPoolSpec {
    /// Construct a model pool rule.
    pub fn new(driver: impl Into<String>, model: impl Into<String>, limit: usize) -> Self {
        Self {
            driver: driver.into(),
            model: model.into(),
            limit,
        }
    }
}

/// Pure scheduler configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerConfig {
    /// Global concurrent model slot limit; `0` means unlimited.
    pub global_slots: usize,
    /// Ordered model pool rules; first match wins.
    pub pools: Vec<ModelPoolSpec>,
    /// Maximum count of threads in `Ready` + `QueuedForSlot`.
    pub max_queued_turns: usize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            global_slots: 0,
            pools: Vec::new(),
            max_queued_turns: DEFAULT_MAX_QUEUED_TURNS,
        }
    }
}

impl SchedulerConfig {
    /// Construct a configuration with the default admission limit.
    pub fn new(global_slots: usize, pools: Vec<ModelPoolSpec>) -> Self {
        Self {
            global_slots,
            pools,
            max_queued_turns: DEFAULT_MAX_QUEUED_TURNS,
        }
    }

    /// Set the maximum queued turn count.
    pub fn with_max_queued_turns(mut self, max_queued_turns: usize) -> Self {
        self.max_queued_turns = max_queued_turns;
        self
    }
}

/// Match a whole-string pattern containing optional `*` wildcards.
///
/// `*` matches any (possibly empty) sequence of characters. A pattern without
/// `*` is an exact literal match.
pub fn model_pattern_matches(pattern: &str, value: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let value: Vec<char> = value.chars().collect();
    let mut pattern_index = 0;
    let mut value_index = 0;
    let mut star_index: Option<usize> = None;
    let mut star_value_index = 0;

    while value_index < value.len() {
        if pattern_index < pattern.len() && pattern[pattern_index] == '*' {
            star_index = Some(pattern_index);
            star_value_index = value_index;
            pattern_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == value[value_index] {
            pattern_index += 1;
            value_index += 1;
        } else if let Some(star) = star_index {
            pattern_index = star + 1;
            star_value_index += 1;
            value_index = star_value_index;
        } else {
            return false;
        }
    }

    while pattern_index < pattern.len() && pattern[pattern_index] == '*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}
