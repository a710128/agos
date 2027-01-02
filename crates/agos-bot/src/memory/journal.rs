//! Append-only per-day journal lines and streaming journal scans.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

use crate::memory::fs as memio;
use crate::memory::model::{is_valid_date, is_valid_evidence_ref};
use crate::memory::state::JOURNAL_SCHEMA_VERSION;
use agos_domain::{MessageId, ThreadId, ToolCallId, TurnId, TurnOutcome};
use serde_json::{Map, Value, json};
use std::path::Path;

/// Journal directory name below the memory root.
pub const JOURNAL_DIR: &str = "journal";

/// One root-turn journal line (identity `(bot_id, root_turn_id)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalLine {
    /// Schema version.
    pub schema_version: u32,
    /// Root turn date (`YYYY-MM-DD`).
    pub date: String,
    /// Assignment timestamp in Unix milliseconds.
    pub ts_ms: u64,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Root turn identifier.
    pub root_turn_id: TurnId,
    /// All internal turn identifiers in this root turn.
    pub turn_ids: Vec<TurnId>,
    /// Terminal outcome.
    pub outcome: TurnOutcome,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Final reply message identifier, when one exists.
    pub reply_message_id: Option<MessageId>,
    /// Message identifiers scoped to the root turn.
    pub message_ids: Vec<MessageId>,
    /// Tool call identifiers scoped to the root turn.
    pub tool_call_ids: Vec<ToolCallId>,
    /// One-line summary of the root turn.
    pub summary: String,
    /// Evidence references.
    pub evidence: Vec<String>,
    /// Collector prompt version (for example `collect@4`).
    pub prompt_version: String,
}

impl JournalLine {
    /// Validate line fields and schema version.
    pub fn validate(&self) -> Result<(), JournalError> {
        if self.schema_version != JOURNAL_SCHEMA_VERSION {
            return Err(JournalError::SchemaVersionMismatch {
                expected: JOURNAL_SCHEMA_VERSION,
                found: self.schema_version,
            });
        }
        if !is_valid_date(&self.date) {
            return Err(JournalError::InvalidDate(self.date.clone()));
        }
        if let Err(error) = memio::validate_text(&self.summary) {
            return Err(JournalError::Corrupt(error.to_string()));
        }
        if self.summary.contains('\n') {
            return Err(JournalError::Corrupt(
                "journal summary must be a single line".to_owned(),
            ));
        }
        for item in &self.evidence {
            if !is_valid_evidence_ref(item) {
                return Err(JournalError::Corrupt(format!(
                    "invalid journal evidence reference {item:?}"
                )));
            }
        }
        if self.prompt_version.trim().is_empty()
            || self
                .prompt_version
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(JournalError::Corrupt(
                "prompt_version must be a non-empty token".to_owned(),
            ));
        }
        if let Err(error) = memio::validate_text(&self.prompt_version) {
            return Err(JournalError::Corrupt(error.to_string()));
        }
        Ok(())
    }

    /// Encode one compact JSONL line including the trailing newline.
    pub fn to_line_string(&self) -> Result<String, JournalError> {
        self.validate()?;
        let value = json!({
            "schema_version": self.schema_version,
            "date": self.date,
            "ts_ms": self.ts_ms,
            "thread_id": self.thread_id.as_str(),
            "root_turn_id": self.root_turn_id.as_str(),
            "turn_ids": self.turn_ids.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
            "outcome": outcome_str(self.outcome),
            "trigger_message_id": self.trigger_message_id.as_str(),
            "reply_message_id": self.reply_message_id.as_ref().map(|id| id.as_str()),
            "message_ids": self.message_ids.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
            "tool_call_ids": self.tool_call_ids.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
            "summary": self.summary,
            "evidence": self.evidence,
            "prompt_version": self.prompt_version,
        });
        let mut line = serde_json::to_string(&value)
            .map_err(|error| JournalError::Corrupt(error.to_string()))?;
        line.push('\n');
        Ok(line)
    }

    /// Parse one JSONL line (line ending optional).
    pub fn from_line_str(line: &str) -> Result<Self, JournalError> {
        let line = line.strip_suffix('\n').unwrap_or(line);
        let value: Value =
            serde_json::from_str(line).map_err(|error| JournalError::Corrupt(error.to_string()))?;
        let Value::Object(object) = value else {
            return Err(JournalError::Corrupt(
                "journal line must be an object".to_owned(),
            ));
        };
        const ALLOWED: &[&str] = &[
            "schema_version",
            "date",
            "ts_ms",
            "thread_id",
            "root_turn_id",
            "turn_ids",
            "outcome",
            "trigger_message_id",
            "reply_message_id",
            "message_ids",
            "tool_call_ids",
            "summary",
            "evidence",
            "prompt_version",
        ];
        for key in object.keys() {
            if !ALLOWED.contains(&key.as_str()) {
                return Err(JournalError::Corrupt(format!(
                    "unknown journal field {key:?}"
                )));
            }
        }
        for key in ALLOWED {
            if !object.contains_key(*key) {
                return Err(JournalError::Corrupt(format!(
                    "missing journal field {key}"
                )));
            }
        }
        let schema_version = match object.get("schema_version") {
            Some(Value::Number(number)) => number
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| JournalError::Corrupt("invalid schema_version".to_owned()))?,
            _ => return Err(JournalError::Corrupt("invalid schema_version".to_owned())),
        };
        if schema_version != JOURNAL_SCHEMA_VERSION {
            return Err(JournalError::SchemaVersionMismatch {
                expected: JOURNAL_SCHEMA_VERSION,
                found: schema_version,
            });
        }
        let date = require_str(&object, "date")?.to_owned();
        let ts_ms = match object.get("ts_ms") {
            Some(Value::Number(number)) => number
                .as_u64()
                .ok_or_else(|| JournalError::Corrupt("invalid ts_ms".to_owned()))?,
            _ => return Err(JournalError::Corrupt("invalid ts_ms".to_owned())),
        };
        let thread_id = ThreadId::parse(require_str(&object, "thread_id")?)
            .map_err(|_| JournalError::Corrupt("invalid thread_id".to_owned()))?;
        let root_turn_id = TurnId::parse(require_str(&object, "root_turn_id")?)
            .map_err(|_| JournalError::Corrupt("invalid root_turn_id".to_owned()))?;
        let turn_ids = parse_id_array(&object, "turn_ids", |text| {
            TurnId::parse(text).map_err(|_| JournalError::Corrupt("invalid turn id".to_owned()))
        })?;
        let outcome = match require_str(&object, "outcome")? {
            "completed" => TurnOutcome::Completed,
            "failed" => TurnOutcome::Failed,
            "cancelled" => TurnOutcome::Cancelled,
            other => {
                return Err(JournalError::Corrupt(format!(
                    "invalid journal outcome {other:?}"
                )));
            }
        };
        let trigger_message_id = MessageId::parse(require_str(&object, "trigger_message_id")?)
            .map_err(|_| JournalError::Corrupt("invalid trigger_message_id".to_owned()))?;
        let reply_message_id = match object.get("reply_message_id") {
            Some(Value::Null) => None,
            Some(Value::String(text)) => Some(
                MessageId::parse(text)
                    .map_err(|_| JournalError::Corrupt("invalid reply_message_id".to_owned()))?,
            ),
            _ => {
                return Err(JournalError::Corrupt("invalid reply_message_id".to_owned()));
            }
        };
        let message_ids = parse_id_array(&object, "message_ids", |text| {
            MessageId::parse(text)
                .map_err(|_| JournalError::Corrupt("invalid message id".to_owned()))
        })?;
        let tool_call_ids = parse_id_array(&object, "tool_call_ids", |text| {
            ToolCallId::parse(text)
                .map_err(|_| JournalError::Corrupt("invalid tool call id".to_owned()))
        })?;
        let summary = require_str(&object, "summary")?.to_owned();
        let evidence = match object.get("evidence") {
            Some(Value::Array(values)) => values
                .iter()
                .map(|value| match value {
                    Value::String(text) => Ok(text.clone()),
                    _ => Err(JournalError::Corrupt(
                        "journal evidence must contain strings".to_owned(),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => return Err(JournalError::Corrupt("invalid evidence".to_owned())),
        };
        let prompt_version = require_str(&object, "prompt_version")?.to_owned();
        let line = Self {
            schema_version,
            date,
            ts_ms,
            thread_id,
            root_turn_id,
            turn_ids,
            outcome,
            trigger_message_id,
            reply_message_id,
            message_ids,
            tool_call_ids,
            summary,
            evidence,
            prompt_version,
        };
        line.validate()?;
        Ok(line)
    }
}

fn outcome_str(outcome: TurnOutcome) -> &'static str {
    match outcome {
        TurnOutcome::Completed => "completed",
        TurnOutcome::Failed => "failed",
        TurnOutcome::Cancelled => "cancelled",
    }
}

fn require_str<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str, JournalError> {
    match object.get(key) {
        Some(Value::String(text)) => Ok(text),
        _ => Err(JournalError::Corrupt(format!(
            "field {key} must be a string"
        ))),
    }
}

fn parse_id_array<T>(
    object: &Map<String, Value>,
    key: &str,
    parse: impl Fn(&str) -> Result<T, JournalError>,
) -> Result<Vec<T>, JournalError> {
    match object.get(key) {
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| match value {
                Value::String(text) => parse(text),
                _ => Err(JournalError::Corrupt(format!(
                    "field {key} must contain strings"
                ))),
            })
            .collect(),
        _ => Err(JournalError::Corrupt(format!(
            "field {key} must be an array"
        ))),
    }
}

/// Journal error surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalError {
    /// Filesystem error.
    Io(String),
    /// Schema version mismatch.
    SchemaVersionMismatch {
        /// Supported version.
        expected: u32,
        /// Found version.
        found: u32,
    },
    /// Date is not a valid `YYYY-MM-DD`.
    InvalidDate(String),
    /// Corrupt line or field.
    Corrupt(String),
}

impl std::fmt::Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(message) => write!(f, "journal I/O error: {message}"),
            Self::SchemaVersionMismatch { expected, found } => write!(
                f,
                "journal schema_version mismatch: expected {expected}, found {found}"
            ),
            Self::InvalidDate(date) => write!(f, "invalid journal date {date:?}"),
            Self::Corrupt(message) => write!(f, "corrupt journal: {message}"),
        }
    }
}

impl std::error::Error for JournalError {}

impl From<memio::FsError> for JournalError {
    fn from(error: memio::FsError) -> Self {
        Self::Io(error.to_string())
    }
}

/// Relative path of the journal file for `date`.
pub fn journal_rel_path(date: &str) -> Result<String, JournalError> {
    if !is_valid_date(date) {
        return Err(JournalError::InvalidDate(date.to_owned()));
    }
    Ok(format!("{JOURNAL_DIR}/{date}.jsonl"))
}

/// Sorted list of journal dates present on disk (names only, no content reads).
pub fn list_journal_dates(memory_root: &Path) -> Result<Vec<String>, JournalError> {
    let names = memio::list_dir_names(memory_root, JOURNAL_DIR)?;
    let mut dates = Vec::new();
    for name in names {
        let Some(stem) = name.strip_suffix(".jsonl") else {
            continue;
        };
        if is_valid_date(stem) {
            dates.push(stem.to_owned());
        }
    }
    dates.sort();
    dates.dedup();
    Ok(dates)
}

/// Latest journal date present on disk, if any.
pub fn latest_journal_date(memory_root: &Path) -> Result<Option<String>, JournalError> {
    Ok(list_journal_dates(memory_root)?.pop())
}

/// Result statistics for a streaming journal scan.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JournalVisit {
    /// Number of day files opened.
    pub files_scanned: usize,
    /// Number of lines parsed successfully.
    pub lines_scanned: usize,
    /// Number of malformed lines skipped.
    pub malformed_lines: usize,
    /// First date file scanned.
    pub first_date: Option<String>,
    /// Last date file scanned.
    pub last_date: Option<String>,
    /// Whether the visitor asked to stop early.
    pub stopped_early: bool,
}

/// Stream journal lines in inclusive date order, invoking `visit` per parsed line.
///
/// Returning `false` from `visit` stops the scan early. Malformed lines
/// (including a torn trailing line) are skipped and counted, never fabricated.
pub fn visit_journal(
    memory_root: &Path,
    date_from: Option<&str>,
    date_to: Option<&str>,
    mut visit: impl FnMut(&JournalLine) -> bool,
) -> Result<JournalVisit, JournalError> {
    if let Some(date) = date_from
        && !is_valid_date(date)
    {
        return Err(JournalError::InvalidDate(date.to_owned()));
    }
    if let Some(date) = date_to
        && !is_valid_date(date)
    {
        return Err(JournalError::InvalidDate(date.to_owned()));
    }
    if let (Some(from), Some(to)) = (date_from, date_to)
        && from > to
    {
        return Err(JournalError::Corrupt(
            "journal date range is reversed".to_owned(),
        ));
    }
    let dates = list_journal_dates(memory_root)?;
    let mut stats = JournalVisit::default();
    for date in dates {
        if let Some(from) = date_from
            && date.as_str() < from
        {
            continue;
        }
        if let Some(to) = date_to
            && date.as_str() > to
        {
            continue;
        }
        let rel = journal_rel_path(&date)?;
        let Some(mut stream) = memio::open_line_stream(memory_root, &rel)? else {
            continue;
        };
        stats.files_scanned += 1;
        if stats.first_date.is_none() {
            stats.first_date = Some(date.clone());
        }
        stats.last_date = Some(date.clone());
        while let Some(line) = stream.next_line() {
            let line = match line {
                Ok(line) => line,
                Err(_) => {
                    stats.malformed_lines += 1;
                    continue;
                }
            };
            if line.trim().is_empty() {
                continue;
            }
            match JournalLine::from_line_str(&line) {
                Ok(parsed) => {
                    stats.lines_scanned += 1;
                    if !visit(&parsed) {
                        stats.stopped_early = true;
                        return Ok(stats);
                    }
                }
                Err(error) => {
                    let _ = error;
                    stats.malformed_lines += 1;
                }
            }
        }
    }
    Ok(stats)
}

/// Read one journal day into memory (bounded to that day).
pub fn read_journal_day(memory_root: &Path, date: &str) -> Result<Vec<JournalLine>, JournalError> {
    let mut lines = Vec::new();
    visit_journal(memory_root, Some(date), Some(date), |line| {
        lines.push(line.clone());
        true
    })?;
    Ok(lines)
}

/// Stream all journal lines to check whether a root turn identity already exists.
pub fn journal_contains_root_turn(
    memory_root: &Path,
    root_turn_id: &TurnId,
) -> Result<bool, JournalError> {
    let mut found = false;
    visit_journal(memory_root, None, None, |line| {
        if &line.root_turn_id == root_turn_id {
            found = true;
            false
        } else {
            true
        }
    })?;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::fs as memio;
    use agos_domain::{DeterministicIdGenerator, IdGenerator};

    fn sample_line(ids: &DeterministicIdGenerator, date: &str, summary: &str) -> JournalLine {
        JournalLine {
            schema_version: JOURNAL_SCHEMA_VERSION,
            date: date.to_owned(),
            ts_ms: 1_700_000_000_000,
            thread_id: ids.next_thread_id(),
            root_turn_id: ids.next_turn_id(),
            turn_ids: vec![ids.next_turn_id()],
            outcome: TurnOutcome::Completed,
            trigger_message_id: ids.next_message_id(),
            reply_message_id: Some(ids.next_message_id()),
            message_ids: vec![ids.next_message_id()],
            tool_call_ids: vec![ids.next_tool_call_id()],
            summary: summary.to_owned(),
            evidence: vec![ids.next_message_id().to_string()],
            prompt_version: "collect@4".to_owned(),
        }
    }

    #[test]
    fn journal_line_roundtrip_and_validation() {
        // INV-MEM-11: journal line shape and identity fields round-trip deterministically.
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let line = sample_line(&ids, "2027-01-01", "root turn summary");
        let encoded = line.to_line_string().expect("encode");
        assert!(encoded.ends_with('\n'));
        let decoded = JournalLine::from_line_str(&encoded).expect("decode");
        assert_eq!(decoded, line);
        let text = encoded.replace("\"schema_version\":1", "\"schema_version\":2");
        assert!(matches!(
            JournalLine::from_line_str(&text),
            Err(JournalError::SchemaVersionMismatch { .. })
        ));
    }

    #[test]
    fn journal_scan_streams_by_date_range_and_skips_malformed() {
        let home = memio::TempHome::new("journal-scan");
        let root = home.path().join("memory");
        memio::ensure_root(&root).expect("root");
        memio::ensure_dir(&root, "journal").expect("journal dir");
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let first = sample_line(&ids, "2027-01-01", "alpha");
        let second = sample_line(&ids, "2027-01-03", "beta");
        memio::write_new_file(
            &root,
            &journal_rel_path("2027-01-01").unwrap(),
            first.to_line_string().unwrap().as_bytes(),
        )
        .expect("write day 1");
        let mut day3 = second.to_line_string().unwrap();
        day3.push_str("{\"torn\":");
        memio::write_new_file(
            &root,
            &journal_rel_path("2027-01-03").unwrap(),
            day3.as_bytes(),
        )
        .expect("write day 3");
        assert_eq!(
            latest_journal_date(&root).unwrap().as_deref(),
            Some("2027-01-03")
        );
        let mut seen = Vec::new();
        let stats = visit_journal(&root, Some("2027-01-02"), Some("2027-01-03"), |line| {
            seen.push(line.summary.clone());
            true
        })
        .expect("scan");
        assert_eq!(seen, vec!["beta"]);
        assert_eq!(stats.malformed_lines, 1);
        assert_eq!(stats.files_scanned, 1);
    }
}
