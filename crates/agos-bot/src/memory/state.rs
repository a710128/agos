//! Internal memory `state.json` schema: monotonic ID counters, journal,
//! pending-work and tidy-watermark base structures for P2/P3.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! P1 defines, reads, writes, and rebuilds this file on corruption; no tidy
//! behavior is faked here.

use serde_json::{Map, Value, json};

use crate::memory::atomic::validate_text_str;
use crate::memory::entry::{EntryId, MemoryEntry};
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::paths::{MemoryCategory, is_valid_date};

/// Current `state.json` schema version.
pub const STATE_SCHEMA_VERSION: u32 = 1;

/// Monotonic next-ID counters per category (next allocated number, >= 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdCounters {
    /// Next `R-` number.
    pub rules: u64,
    /// Next `K-` number.
    pub knowledge: u64,
    /// Next `F-` number.
    pub facts: u64,
}

impl Default for IdCounters {
    fn default() -> Self {
        Self {
            rules: 1,
            knowledge: 1,
            facts: 1,
        }
    }
}

impl IdCounters {
    /// Next number for a category.
    pub fn next_for(&self, category: MemoryCategory) -> u64 {
        match category {
            MemoryCategory::Rules => self.rules,
            MemoryCategory::Knowledge => self.knowledge,
            MemoryCategory::Facts => self.facts,
        }
    }

    /// Advance the category counter past `used_number`.
    pub fn bump_past(&mut self, category: MemoryCategory, used_number: u64) {
        let slot = match category {
            MemoryCategory::Rules => &mut self.rules,
            MemoryCategory::Knowledge => &mut self.knowledge,
            MemoryCategory::Facts => &mut self.facts,
        };
        if *slot <= used_number {
            *slot = used_number.saturating_add(1);
        }
    }

    /// Set the next number for a category (must be >= 1).
    pub fn set_next(&mut self, category: MemoryCategory, next: u64) {
        let slot = match category {
            MemoryCategory::Rules => &mut self.rules,
            MemoryCategory::Knowledge => &mut self.knowledge,
            MemoryCategory::Facts => &mut self.facts,
        };
        *slot = next.max(1);
    }

    /// Take and increment the next number for a category.
    pub fn take_next(&mut self, category: MemoryCategory) -> u64 {
        let next = self.next_for(category).max(1);
        self.set_next(category, next.saturating_add(1));
        next
    }
}

/// Journal state base (last appended date/ts).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalState {
    /// Last journal date appended.
    pub last_date: Option<String>,
    /// Last journal timestamp appended.
    pub last_appended_ts: Option<u64>,
}

/// Tidy watermark/version base state (used by P3; no tidy behavior in P1).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TidyState {
    /// Last successfully tidied journal date watermark.
    pub watermark_date: Option<String>,
    /// Last successful tidy timestamp in ms.
    pub last_success_ts: Option<u64>,
    /// Prompt asset version used by tidy.
    pub prompt_version: Option<String>,
    /// Tidy rule/impl version.
    pub tidy_version: Option<String>,
}

/// Persisted pending work item base structure (used by P2/P3 compensation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTask {
    /// Task kind (`turn_summary`/`tidy` etc.).
    pub kind: String,
    /// Thread id associated with the task.
    pub thread_id: String,
    /// Turn id associated with the task.
    pub turn_id: String,
    /// Attempt count.
    pub attempts: u32,
}

/// Complete `state.json` document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryState {
    /// Schema version (`1`).
    pub schema_version: u32,
    /// Monotonic ID counters.
    pub next_ids: IdCounters,
    /// Journal watermarks.
    pub journal: JournalState,
    /// Tidy watermarks/versions.
    pub tidy: TidyState,
    /// Pending background work base structure.
    pub pending: Vec<PendingTask>,
    /// Optional injected update timestamp.
    pub updated_at_ms: Option<u64>,
}

impl Default for MemoryState {
    fn default() -> Self {
        Self {
            schema_version: STATE_SCHEMA_VERSION,
            next_ids: IdCounters::default(),
            journal: JournalState::default(),
            tidy: TidyState::default(),
            pending: Vec::new(),
            updated_at_ms: None,
        }
    }
}

impl MemoryState {
    /// Build a fresh default state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Rebuild counters from the maximum existing IDs; pending/tidy default.
    pub fn rebuild_from_entries<'a>(entries: impl IntoIterator<Item = &'a MemoryEntry>) -> Self {
        let mut state = Self::default();
        for entry in entries {
            state
                .next_ids
                .bump_past(entry.id.category(), u64::from(entry.id.number()));
        }
        state
    }

    /// Ensure counters are at least past every existing entry ID.
    pub fn observe_entries<'a>(&mut self, entries: impl IntoIterator<Item = &'a MemoryEntry>) {
        for entry in entries {
            self.next_ids
                .bump_past(entry.id.category(), u64::from(entry.id.number()));
        }
    }

    /// Serialize to pretty deterministic JSON text.
    pub fn to_json(&self) -> MemoryResult<String> {
        let pending: Vec<Value> = self
            .pending
            .iter()
            .map(|task| {
                json!({
                    "kind": &task.kind,
                    "thread_id": &task.thread_id,
                    "turn_id": &task.turn_id,
                    "attempts": task.attempts,
                })
            })
            .collect();
        let value = json!({
            "schema_version": self.schema_version,
            "next_ids": {
                "rules": self.next_ids.rules,
                "knowledge": self.next_ids.knowledge,
                "facts": self.next_ids.facts,
            },
            "journal": {
                "last_date": &self.journal.last_date,
                "last_appended_ts": self.journal.last_appended_ts,
            },
            "tidy": {
                "watermark_date": &self.tidy.watermark_date,
                "last_success_ts": self.tidy.last_success_ts,
                "prompt_version": &self.tidy.prompt_version,
                "tidy_version": &self.tidy.tidy_version,
            },
            "pending": pending,
            "updated_at_ms": self.updated_at_ms,
        });
        let text = serde_json::to_string_pretty(&value).map_err(|_| {
            MemoryError::InvalidConfig("failed to serialize memory state".to_owned())
        })?;
        validate_text_str(&text)?;
        Ok(text)
    }

    /// Parse and validate a `state.json` document.
    pub fn parse(text: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(text).map_err(|_| "invalid JSON".to_owned())?;
        let object = value
            .as_object()
            .ok_or_else(|| "state must be a JSON object".to_owned())?;
        let schema_version = object
            .get("schema_version")
            .and_then(Value::as_u64)
            .ok_or_else(|| "missing integer schema_version".to_owned())?;
        if schema_version != u64::from(STATE_SCHEMA_VERSION) {
            return Err(format!("unsupported state schema_version {schema_version}"));
        }
        let next_ids_value = object
            .get("next_ids")
            .and_then(Value::as_object)
            .ok_or_else(|| "missing next_ids object".to_owned())?;
        let next_ids = IdCounters {
            rules: counter(next_ids_value, "rules")?,
            knowledge: counter(next_ids_value, "knowledge")?,
            facts: counter(next_ids_value, "facts")?,
        };
        let journal_value = optional_object(object, "journal")?;
        let journal = JournalState {
            last_date: optional_date(journal_value, "last_date")?,
            last_appended_ts: optional_u64(journal_value, "last_appended_ts")?,
        };
        let tidy_value = optional_object(object, "tidy")?;
        let tidy = TidyState {
            watermark_date: optional_date(tidy_value, "watermark_date")?,
            last_success_ts: optional_u64(tidy_value, "last_success_ts")?,
            prompt_version: optional_string(tidy_value, "prompt_version")?,
            tidy_version: optional_string(tidy_value, "tidy_version")?,
        };
        let mut pending = Vec::new();
        if let Some(pending_value) = object.get("pending") {
            let items = pending_value
                .as_array()
                .ok_or_else(|| "pending must be an array".to_owned())?;
            for item in items {
                let item = item
                    .as_object()
                    .ok_or_else(|| "pending item must be an object".to_owned())?;
                let task = PendingTask {
                    kind: required_string(item, "kind")?,
                    thread_id: required_string(item, "thread_id")?,
                    turn_id: required_string(item, "turn_id")?,
                    attempts: u32::try_from(
                        item.get("attempts").and_then(Value::as_u64).unwrap_or(0),
                    )
                    .map_err(|_| "pending attempts out of range".to_owned())?,
                };
                validate_pending(&task)?;
                pending.push(task);
            }
        }
        let updated_at_ms = optional_u64(object, "updated_at_ms")?;
        let state = Self {
            schema_version: STATE_SCHEMA_VERSION,
            next_ids,
            journal,
            tidy,
            pending,
            updated_at_ms,
        };
        for (category, counter) in [
            (MemoryCategory::Rules, state.next_ids.rules),
            (MemoryCategory::Knowledge, state.next_ids.knowledge),
            (MemoryCategory::Facts, state.next_ids.facts),
        ] {
            if counter == 0 {
                return Err(format!(
                    "state next_ids.{} must be >= 1",
                    category.store_name()
                ));
            }
        }
        Ok(state)
    }

    /// Next monotonic ID for a category without mutating counters.
    pub fn peek_next_id(&self, category: MemoryCategory) -> MemoryResult<EntryId> {
        let next = self.next_ids.next_for(category);
        let number = u32::try_from(next)
            .map_err(|_| MemoryError::InvalidEntry("entry id space exhausted".to_owned()))?;
        EntryId::new(category, number)
    }
}

fn validate_pending(task: &PendingTask) -> Result<(), String> {
    for (name, value) in [
        ("kind", task.kind.as_str()),
        ("thread_id", task.thread_id.as_str()),
        ("turn_id", task.turn_id.as_str()),
    ] {
        if value.is_empty()
            || value
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(format!("pending {name} is invalid"));
        }
    }
    Ok(())
}

fn counter(object: &Map<String, Value>, key: &str) -> Result<u64, String> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("next_ids.{key} must be an integer"))
}

fn optional_object<'a>(
    object: &'a Map<String, Value>,
    key: &str,
) -> Result<&'a Map<String, Value>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(empty_object()),
        Some(Value::Object(value)) => Ok(value),
        Some(_) => Err(format!("field {key} must be an object")),
    }
}

fn empty_object() -> &'static Map<String, Value> {
    static EMPTY: std::sync::OnceLock<Map<String, Value>> = std::sync::OnceLock::new();
    EMPTY.get_or_init(Map::new)
}

fn optional_date(object: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    let value = optional_string(object, key)?;
    if let Some(date) = &value
        && !is_valid_date(date)
    {
        return Err(format!("field {key} must be YYYY-MM-DD"));
    }
    Ok(value)
}

fn optional_string(object: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(format!("field {key} must be a string or null")),
    }
}

fn optional_u64(object: &Map<String, Value>, key: &str) -> Result<Option<u64>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("field {key} must be an unsigned integer")),
        Some(_) => Err(format!("field {key} must be an unsigned integer or null")),
    }
}

fn required_string(object: &Map<String, Value>, key: &str) -> Result<String, String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("missing string field {key}"))
}
