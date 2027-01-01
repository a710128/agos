//! Journal JSONL schema, validation, serialization, and query types.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! Journal records are one JSON object per line in
//! `journal/YYYY-MM-DD.jsonl`, storing a turn summary plus original
//! `thread_id`/`turn_id`/message/event references (never the full transcript).

use serde_json::{Map, Value, json};

use crate::memory::atomic::validate_text_str;
use crate::memory::config::MemoryConfig;
use crate::memory::entry::{MAX_ENTRY_LIST_ITEMS, validate_evidence_ref};
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::paths::is_valid_date;

/// Current journal record schema version.
pub const JOURNAL_SCHEMA_VERSION: u32 = 1;
/// Default search result limit.
pub const DEFAULT_QUERY_LIMIT: usize = 50;
/// Maximum search result limit.
pub const MAX_QUERY_LIMIT: usize = 200;
/// Maximum length of an identifier-like journal field.
pub const MAX_JOURNAL_ID_CHARS: usize = 128;
/// Maximum length of an arbitrary journal reference string.
pub const MAX_JOURNAL_REF_CHARS: usize = 512;

/// One journal entry (`turn summary` record).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRecord {
    /// Schema version (`1`).
    pub schema_version: u32,
    /// Journal record identifier.
    pub id: String,
    /// Calendar date `YYYY-MM-DD` (also determines the journal shard file).
    pub date: String,
    /// Injected Unix timestamp in milliseconds.
    pub ts: u64,
    /// Record kind (`turn_summary` etc.).
    pub kind: String,
    /// Optional Bot id; when present it must match the owning Bot.
    pub bot_id: Option<String>,
    /// Source Thread identifier (idempotency key part).
    pub thread_id: String,
    /// Turn identifier (idempotency key part).
    pub turn_id: String,
    /// Optional triggering message identifier.
    pub trigger_message_id: Option<String>,
    /// Referenced message identifiers.
    pub message_ids: Vec<String>,
    /// Referenced event/message source refs.
    pub source_refs: Vec<String>,
    /// Turn summary text.
    pub summary: String,
    /// Turn outcome label (success/failure/tool_continue/interrupted etc.).
    pub outcome: String,
    /// Confirmation evidence references.
    pub confirmation: Vec<String>,
    /// Candidate memory categories/types mentioned by extraction.
    pub candidate_types: Vec<String>,
    /// Prompt asset version used.
    pub prompt_version: Option<String>,
    /// Extractor version used.
    pub extractor_version: Option<String>,
}

impl JournalRecord {
    /// Construct a minimal turn-summary record; callers fill references and
    /// evidence.
    pub fn turn_summary(
        id: impl Into<String>,
        date: impl Into<String>,
        ts: u64,
        thread_id: impl Into<String>,
        turn_id: impl Into<String>,
        summary: impl Into<String>,
        outcome: impl Into<String>,
    ) -> Self {
        Self {
            schema_version: JOURNAL_SCHEMA_VERSION,
            id: id.into(),
            date: date.into(),
            ts,
            kind: "turn_summary".to_owned(),
            bot_id: None,
            thread_id: thread_id.into(),
            turn_id: turn_id.into(),
            trigger_message_id: None,
            message_ids: Vec::new(),
            source_refs: Vec::new(),
            summary: summary.into(),
            outcome: outcome.into(),
            confirmation: Vec::new(),
            candidate_types: Vec::new(),
            prompt_version: None,
            extractor_version: None,
        }
    }

    /// Validate schema, references, and text limits.
    pub fn validate(&self, config: &MemoryConfig) -> MemoryResult<()> {
        if self.schema_version != JOURNAL_SCHEMA_VERSION {
            return Err(MemoryError::InvalidJournal(format!(
                "unsupported journal schema_version {}",
                self.schema_version
            )));
        }
        validate_identifier("id", &self.id)?;
        if !is_valid_date(&self.date) {
            return Err(MemoryError::InvalidJournal(
                "journal date must be YYYY-MM-DD".to_owned(),
            ));
        }
        validate_identifier("kind", &self.kind)?;
        validate_identifier("thread_id", &self.thread_id)?;
        validate_identifier("turn_id", &self.turn_id)?;
        validate_optional_identifier("bot_id", self.bot_id.as_deref())?;
        validate_optional_identifier("trigger_message_id", self.trigger_message_id.as_deref())?;
        validate_optional_identifier("prompt_version", self.prompt_version.as_deref())?;
        validate_optional_identifier("extractor_version", self.extractor_version.as_deref())?;
        validate_journal_string("outcome", &self.outcome, 64)?;
        validate_journal_string("summary", &self.summary, config.max_entry_chars)?;
        validate_journal_array("message_ids", &self.message_ids, false)?;
        validate_journal_array("source_refs", &self.source_refs, true)?;
        validate_journal_array("confirmation", &self.confirmation, true)?;
        validate_journal_array("candidate_types", &self.candidate_types, false)?;
        Ok(())
    }

    /// Serialize as a compact single-line JSON object.
    pub fn to_json_line(&self) -> MemoryResult<String> {
        let value = json!({
            "schema_version": self.schema_version,
            "id": &self.id,
            "date": &self.date,
            "ts": self.ts,
            "kind": &self.kind,
            "bot_id": &self.bot_id,
            "thread_id": &self.thread_id,
            "turn_id": &self.turn_id,
            "trigger_message_id": &self.trigger_message_id,
            "message_ids": &self.message_ids,
            "source_refs": &self.source_refs,
            "summary": &self.summary,
            "outcome": &self.outcome,
            "confirmation": &self.confirmation,
            "candidate_types": &self.candidate_types,
            "prompt_version": &self.prompt_version,
            "extractor_version": &self.extractor_version,
        });
        let line = serde_json::to_string(&value)
            .map_err(|_| MemoryError::InvalidJournal("failed to serialize record".to_owned()))?;
        validate_text_str(&line)?;
        if line.contains('\n') || line.contains('\r') {
            return Err(MemoryError::InvalidJournal(
                "journal line must be a single line".to_owned(),
            ));
        }
        Ok(line)
    }

    /// Parse and validate one JSONL line.
    pub fn parse(line: &str, config: &MemoryConfig) -> Result<Self, String> {
        let value: Value = serde_json::from_str(line).map_err(|_| "invalid JSON".to_owned())?;
        let object = value
            .as_object()
            .ok_or_else(|| "journal record must be a JSON object".to_owned())?;
        let schema_version = required_u64(object, "schema_version")?;
        let schema_version =
            u32::try_from(schema_version).map_err(|_| "schema_version out of range".to_owned())?;
        let id = required_string(object, "id")?.to_owned();
        let date = required_string(object, "date")?.to_owned();
        let ts = required_u64(object, "ts")?;
        let kind = required_string(object, "kind")?.to_owned();
        let bot_id = optional_string(object, "bot_id")?;
        let thread_id = required_string(object, "thread_id")?.to_owned();
        let turn_id = required_string(object, "turn_id")?.to_owned();
        let trigger_message_id = optional_string(object, "trigger_message_id")?;
        let message_ids = required_string_array(object, "message_ids")?;
        let source_refs = required_string_array(object, "source_refs")?;
        let summary = required_string(object, "summary")?.to_owned();
        let outcome = required_string(object, "outcome")?.to_owned();
        let confirmation = required_string_array(object, "confirmation")?;
        let candidate_types = required_string_array(object, "candidate_types")?;
        let prompt_version = optional_string(object, "prompt_version")?;
        let extractor_version = optional_string(object, "extractor_version")?;
        let record = Self {
            schema_version,
            id,
            date,
            ts,
            kind,
            bot_id,
            thread_id,
            turn_id,
            trigger_message_id,
            message_ids,
            source_refs,
            summary,
            outcome,
            confirmation,
            candidate_types,
            prompt_version,
            extractor_version,
        };
        record.validate(config).map_err(|error| error.to_string())?;
        Ok(record)
    }

    /// Whether this record matches a query's keyword tokens.
    pub(crate) fn matches_keyword(&self, keyword: &str) -> bool {
        let tokens: Vec<String> = keyword
            .split_whitespace()
            .map(|token| token.to_lowercase())
            .collect();
        if tokens.is_empty() {
            return true;
        }
        let haystack = format!(
            "{} {} {} {} {} {}",
            self.summary,
            self.outcome,
            self.thread_id,
            self.turn_id,
            self.kind,
            self.candidate_types.join(" ")
        )
        .to_lowercase();
        tokens.iter().all(|token| haystack.contains(token))
    }
}

/// Journal search query supported by the read-only memory APIs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalQuery {
    /// Exact date filter `YYYY-MM-DD`.
    pub date: Option<String>,
    /// Inclusive lower date bound.
    pub date_from: Option<String>,
    /// Inclusive upper date bound.
    pub date_to: Option<String>,
    /// Exact thread id filter.
    pub thread_id: Option<String>,
    /// Exact turn id filter.
    pub turn_id: Option<String>,
    /// Case-insensitive keyword filter (whitespace-separated AND tokens).
    pub keyword: Option<String>,
    /// Result limit (default 50, clamped to 200).
    pub limit: Option<usize>,
}

impl JournalQuery {
    /// Validate query filter formats and derive an effective limit.
    pub fn validate(&self) -> MemoryResult<usize> {
        if let Some(date) = &self.date
            && !is_valid_date(date)
        {
            return Err(MemoryError::InvalidJournal(
                "journal query date must be YYYY-MM-DD".to_owned(),
            ));
        }
        if let Some(date) = &self.date_from
            && !is_valid_date(date)
        {
            return Err(MemoryError::InvalidJournal(
                "journal query date_from must be YYYY-MM-DD".to_owned(),
            ));
        }
        if let Some(date) = &self.date_to
            && !is_valid_date(date)
        {
            return Err(MemoryError::InvalidJournal(
                "journal query date_to must be YYYY-MM-DD".to_owned(),
            ));
        }
        if let (Some(from), Some(to)) = (&self.date_from, &self.date_to)
            && from > to
        {
            return Err(MemoryError::InvalidJournal(
                "journal query date_from must not exceed date_to".to_owned(),
            ));
        }
        for (name, value) in [
            ("thread_id", self.thread_id.as_deref()),
            ("turn_id", self.turn_id.as_deref()),
        ] {
            if let Some(value) = value
                && (value.is_empty()
                    || value
                        .chars()
                        .any(|ch| ch.is_control() || ch.is_whitespace()))
            {
                return Err(MemoryError::InvalidJournal(format!(
                    "journal query {name} is invalid"
                )));
            }
        }
        if let Some(keyword) = &self.keyword {
            validate_text_str(keyword)?;
            if keyword.chars().count() > 256 {
                return Err(MemoryError::InvalidJournal(
                    "journal query keyword is too long".to_owned(),
                ));
            }
        }
        let limit = self.limit.unwrap_or(DEFAULT_QUERY_LIMIT);
        if limit == 0 {
            return Err(MemoryError::InvalidJournal(
                "journal query limit must be > 0".to_owned(),
            ));
        }
        Ok(limit.min(MAX_QUERY_LIMIT))
    }

    /// Whether a journal record matches this query's filters.
    pub(crate) fn matches(&self, record: &JournalRecord) -> bool {
        if let Some(date) = &self.date
            && &record.date != date
        {
            return false;
        }
        if let Some(from) = &self.date_from
            && &record.date < from
        {
            return false;
        }
        if let Some(to) = &self.date_to
            && &record.date > to
        {
            return false;
        }
        if let Some(thread_id) = &self.thread_id
            && &record.thread_id != thread_id
        {
            return false;
        }
        if let Some(turn_id) = &self.turn_id
            && &record.turn_id != turn_id
        {
            return false;
        }
        if let Some(keyword) = &self.keyword
            && !record.matches_keyword(keyword)
        {
            return false;
        }
        true
    }
}

/// Summary hit returned by journal search (logical ref + summary + refs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalHit {
    /// Journal record ID.
    pub id: String,
    /// Journal date.
    pub date: String,
    /// 1-based line in the daily journal file.
    pub line: usize,
    /// Logical journal path `journal/YYYY-MM-DD.jsonl`.
    pub logical_path: String,
    /// Injected timestamp in ms.
    pub ts: u64,
    /// Record kind.
    pub kind: String,
    /// Source thread id.
    pub thread_id: String,
    /// Turn id.
    pub turn_id: String,
    /// Turn summary.
    pub summary: String,
    /// Outcome label.
    pub outcome: String,
    /// Referenced message ids.
    pub message_ids: Vec<String>,
    /// Referenced source/event refs.
    pub source_refs: Vec<String>,
}

/// Full journal record view with logical file reference and line number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRecordView {
    /// Parsed record.
    pub record: JournalRecord,
    /// Logical journal path.
    pub logical_path: String,
    /// 1-based line number.
    pub line: usize,
}

/// Outcome of an idempotent journal append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalAppend {
    /// A new record line was appended.
    Appended {
        /// Journal date.
        date: String,
        /// 1-based line number.
        line: usize,
        /// Record ID.
        id: String,
    },
    /// A record for the same `(thread_id, turn_id)` already exists.
    Existing {
        /// Journal date of the existing record.
        date: String,
        /// 1-based line number of the existing record.
        line: usize,
        /// Existing record ID.
        id: String,
    },
}

fn validate_identifier(field: &str, value: &str) -> MemoryResult<()> {
    if value.is_empty()
        || value.chars().count() > MAX_JOURNAL_ID_CHARS
        || value
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err(MemoryError::InvalidJournal(format!(
            "journal {field} format is invalid"
        )));
    }
    Ok(())
}

fn validate_optional_identifier(field: &str, value: Option<&str>) -> MemoryResult<()> {
    if let Some(value) = value {
        validate_identifier(field, value)?;
    }
    Ok(())
}

fn validate_journal_string(field: &str, value: &str, max_chars: usize) -> MemoryResult<()> {
    if value.is_empty() {
        return Err(MemoryError::InvalidJournal(format!(
            "journal {field} must not be empty"
        )));
    }
    validate_text_str(value)?;
    if value.chars().any(|ch| ch.is_control()) {
        return Err(MemoryError::InvalidJournal(format!(
            "journal {field} contains control characters"
        )));
    }
    if value.chars().count() > max_chars {
        return Err(MemoryError::TooLarge(format!(
            "journal {field} exceeds maximum length"
        )));
    }
    Ok(())
}

fn validate_journal_array(field: &str, values: &[String], evidence_refs: bool) -> MemoryResult<()> {
    if values.len() > MAX_ENTRY_LIST_ITEMS {
        return Err(MemoryError::InvalidJournal(format!(
            "journal {field} has too many items"
        )));
    }
    for value in values {
        if value.is_empty()
            || value.chars().count() > MAX_JOURNAL_REF_CHARS
            || value.chars().any(|ch| ch.is_control())
        {
            return Err(MemoryError::InvalidJournal(format!(
                "journal {field} item format is invalid"
            )));
        }
        if evidence_refs {
            validate_evidence_ref(field, value)
                .map_err(|error| MemoryError::InvalidJournal(error.to_string()))?;
        }
    }
    Ok(())
}

fn required_string<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str, String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing string field {key}"))
}

fn optional_string(object: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(format!("field {key} must be a string or null")),
    }
}

fn required_u64(object: &Map<String, Value>, key: &str) -> Result<u64, String> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("missing integer field {key}"))
}

fn required_string_array(object: &Map<String, Value>, key: &str) -> Result<Vec<String>, String> {
    let values = object
        .get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| format!("missing array field {key}"))?;
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        out.push(
            value
                .as_str()
                .ok_or_else(|| format!("field {key} must be an array of strings"))?
                .to_owned(),
        );
    }
    Ok(out)
}
