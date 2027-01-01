//! Derived text index over memory entry files and per-day journal files.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/memory-store.md
//!
//! The index is a derived view only: memory files and journal files remain the
//! source of truth. Entry index lives in `index/entries.jsonl`; journal index
//! is split per day under `index/journal/<YYYY-MM-DD>.jsonl` so opening a store
//! or querying one date never reads all historical journal index files. Index
//! files are rebuilt automatically when missing, stale, or corrupt. No
//! embedding or external search dependency is used.

use serde_json::{Map, Value, json};

use crate::memory::entry::{MemoryEntry, MemoryOrigin, MemoryStatus};
use crate::memory::error::MemoryResult;
use crate::memory::journal::JournalRecord;
use crate::memory::paths::{MemoryCategory, MemoryPath};

/// Derived index schema version.
pub const INDEX_SCHEMA_VERSION: u32 = 1;
/// Relative path of the derived entry index file.
pub const ENTRY_INDEX_FILE: &str = "index/entries.jsonl";
/// Relative path of the derived index manifest.
pub const INDEX_MANIFEST_FILE: &str = "index/manifest.json";

/// Relative path of one derived per-day journal index file.
pub fn journal_index_file(date: &str) -> String {
    format!("index/journal/{date}.jsonl")
}

/// Relative path of one derived per-day lightweight journal key index file.
pub fn journal_keys_file(date: &str) -> String {
    format!("index/journal-keys/{date}.jsonl")
}

/// Derived index manifest (entry count + journal dates with index shards).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexManifest {
    /// Schema version.
    pub schema_version: u32,
    /// Number of entry index records.
    pub entry_count: usize,
    /// Sorted journal dates present in the namespace.
    pub journal_dates: Vec<String>,
}

impl IndexManifest {
    /// Build a manifest from counts and sorted journal dates.
    pub fn new(entry_count: usize, journal_dates: impl IntoIterator<Item = String>) -> Self {
        let mut dates: Vec<String> = journal_dates.into_iter().collect();
        dates.sort();
        dates.dedup();
        Self {
            schema_version: INDEX_SCHEMA_VERSION,
            entry_count,
            journal_dates: dates,
        }
    }

    /// Render deterministic pretty JSON text.
    pub fn render(&self) -> String {
        let value = json!({
            "schema_version": self.schema_version,
            "entry_count": self.entry_count,
            "journal_dates": &self.journal_dates,
        });
        serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_owned()) + "\n"
    }

    /// Parse and validate manifest text.
    pub fn parse(text: &str) -> Result<Self, String> {
        let value: Value =
            serde_json::from_str(text).map_err(|_| "invalid manifest JSON".to_owned())?;
        let object = value
            .as_object()
            .ok_or_else(|| "manifest must be an object".to_owned())?;
        let schema = required_u64(object, "schema_version")?;
        if schema != u64::from(INDEX_SCHEMA_VERSION) {
            return Err("unsupported manifest schema_version".to_owned());
        }
        let entry_count = usize::try_from(required_u64(object, "entry_count")?)
            .map_err(|_| "entry_count out of range".to_owned())?;
        let journal_dates = required_string_array(object, "journal_dates")?;
        Ok(Self {
            schema_version: INDEX_SCHEMA_VERSION,
            entry_count,
            journal_dates,
        })
    }
}

/// Derived index record for one entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryIndexRecord {
    /// Entry ID string.
    pub id: String,
    /// Category.
    pub category: MemoryCategory,
    /// Entry date.
    pub date: String,
    /// Status.
    pub status: MemoryStatus,
    /// Scope string.
    pub scope: String,
    /// Origin.
    pub origin: MemoryOrigin,
    /// Tags.
    pub tags: Vec<String>,
    /// Title.
    pub title: String,
    /// Body snippet.
    pub snippet: String,
    /// Logical source path.
    pub logical_path: String,
    /// 1-based start line.
    pub line_start: usize,
    /// 1-based end line.
    pub line_end: usize,
    /// Pinned marker.
    pub pinned: bool,
    /// User marker.
    pub user: bool,
}

impl EntryIndexRecord {
    /// Build an index record from an entry and its logical location.
    pub fn from_entry(
        entry: &MemoryEntry,
        path: &MemoryPath,
        line_start: usize,
        line_end: usize,
    ) -> Self {
        Self {
            id: entry.id.to_canonical_string(),
            category: entry.id.category(),
            date: entry.date.clone(),
            status: entry.status,
            scope: entry.scope.to_canonical_string(),
            origin: entry.origin,
            tags: entry.tags.clone(),
            title: entry.title.clone(),
            snippet: entry.snippet(120),
            logical_path: path.to_logical_string(),
            line_start,
            line_end,
            pinned: entry.pinned,
            user: entry.user,
        }
    }

    /// Serialize as a compact JSON object.
    pub fn to_json(&self) -> String {
        json!({
            "schema_version": INDEX_SCHEMA_VERSION,
            "kind": "entry",
            "id": &self.id,
            "category": self.category.store_name(),
            "date": &self.date,
            "status": self.status.as_str(),
            "scope": &self.scope,
            "origin": self.origin.as_str(),
            "tags": &self.tags,
            "title": &self.title,
            "snippet": &self.snippet,
            "logical_path": &self.logical_path,
            "line_start": self.line_start,
            "line_end": self.line_end,
            "pinned": self.pinned,
            "user": self.user,
        })
        .to_string()
    }

    /// Parse a derived index line.
    pub fn parse(line: &str) -> Result<Self, String> {
        let value: Value =
            serde_json::from_str(line).map_err(|_| "invalid index JSON".to_owned())?;
        let object = value
            .as_object()
            .ok_or_else(|| "index entry must be an object".to_owned())?;
        if required_str(object, "kind")? != "entry" {
            return Err("index line kind is not entry".to_owned());
        }
        let schema = required_u64(object, "schema_version")?;
        if schema != u64::from(INDEX_SCHEMA_VERSION) {
            return Err("unsupported index schema_version".to_owned());
        }
        let category = MemoryCategory::parse(required_str(object, "category")?)
            .ok_or_else(|| "invalid index category".to_owned())?;
        let status = MemoryStatus::parse(required_str(object, "status")?)
            .map_err(|error| error.to_string())?;
        let origin = MemoryOrigin::parse(required_str(object, "origin")?)
            .map_err(|error| error.to_string())?;
        let tags = required_string_array(object, "tags")?;
        Ok(Self {
            id: required_str(object, "id")?.to_owned(),
            category,
            date: required_str(object, "date")?.to_owned(),
            status,
            scope: required_str(object, "scope")?.to_owned(),
            origin,
            tags,
            title: required_str(object, "title")?.to_owned(),
            snippet: required_str(object, "snippet")?.to_owned(),
            logical_path: required_str(object, "logical_path")?.to_owned(),
            line_start: usize::try_from(required_u64(object, "line_start")?)
                .map_err(|_| "line_start out of range".to_owned())?,
            line_end: usize::try_from(required_u64(object, "line_end")?)
                .map_err(|_| "line_end out of range".to_owned())?,
            pinned: required_bool(object, "pinned")?,
            user: required_bool(object, "user")?,
        })
    }
}

/// Derived index record for one journal record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalIndexRecord {
    /// Journal record ID.
    pub id: String,
    /// Journal date.
    pub date: String,
    /// 1-based line.
    pub line: usize,
    /// Logical journal path.
    pub logical_path: String,
    /// Timestamp ms.
    pub ts: u64,
    /// Record kind.
    pub kind: String,
    /// Thread id.
    pub thread_id: String,
    /// Turn id.
    pub turn_id: String,
    /// Summary.
    pub summary: String,
    /// Outcome.
    pub outcome: String,
    /// Message ids.
    pub message_ids: Vec<String>,
    /// Source refs.
    pub source_refs: Vec<String>,
}

impl JournalIndexRecord {
    /// Build an index record from a journal record.
    pub fn from_record(record: &JournalRecord, line: usize) -> Self {
        let logical_path = MemoryPath::Journal {
            date: record.date.clone(),
        }
        .to_logical_string();
        Self {
            id: record.id.clone(),
            date: record.date.clone(),
            line,
            logical_path,
            ts: record.ts,
            kind: record.kind.clone(),
            thread_id: record.thread_id.clone(),
            turn_id: record.turn_id.clone(),
            summary: record.summary.clone(),
            outcome: record.outcome.clone(),
            message_ids: record.message_ids.clone(),
            source_refs: record.source_refs.clone(),
        }
    }

    /// Serialize as a compact JSON object.
    pub fn to_json(&self) -> String {
        json!({
            "schema_version": INDEX_SCHEMA_VERSION,
            "kind": "journal",
            "id": &self.id,
            "date": &self.date,
            "line": self.line,
            "logical_path": &self.logical_path,
            "ts": self.ts,
            "kind_label": &self.kind,
            "thread_id": &self.thread_id,
            "turn_id": &self.turn_id,
            "summary": &self.summary,
            "outcome": &self.outcome,
            "message_ids": &self.message_ids,
            "source_refs": &self.source_refs,
        })
        .to_string()
    }

    /// Parse a derived journal index line.
    pub fn parse(line: &str) -> Result<Self, String> {
        let value: Value =
            serde_json::from_str(line).map_err(|_| "invalid index JSON".to_owned())?;
        let object = value
            .as_object()
            .ok_or_else(|| "index journal must be an object".to_owned())?;
        if required_str(object, "kind")? != "journal" {
            return Err("index line kind is not journal".to_owned());
        }
        let schema = required_u64(object, "schema_version")?;
        if schema != u64::from(INDEX_SCHEMA_VERSION) {
            return Err("unsupported index schema_version".to_owned());
        }
        Ok(Self {
            id: required_str(object, "id")?.to_owned(),
            date: required_str(object, "date")?.to_owned(),
            line: usize::try_from(required_u64(object, "line")?)
                .map_err(|_| "line out of range".to_owned())?,
            logical_path: required_str(object, "logical_path")?.to_owned(),
            ts: required_u64(object, "ts")?,
            kind: required_str(object, "kind_label")?.to_owned(),
            thread_id: required_str(object, "thread_id")?.to_owned(),
            turn_id: required_str(object, "turn_id")?.to_owned(),
            summary: required_str(object, "summary")?.to_owned(),
            outcome: required_str(object, "outcome")?.to_owned(),
            message_ids: required_string_array(object, "message_ids")?,
            source_refs: required_string_array(object, "source_refs")?,
        })
    }
}

/// Lightweight per-record journal key view (idempotency key + record id + line).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalKeyRecord {
    /// Journal record ID.
    pub id: String,
    /// Journal date.
    pub date: String,
    /// 1-based line in the daily journal file.
    pub line: usize,
    /// Source thread id.
    pub thread_id: String,
    /// Turn id.
    pub turn_id: String,
}

impl JournalKeyRecord {
    /// Build a key record from a full journal record and line number.
    pub fn from_journal_record(record: &JournalRecord, line: usize) -> Self {
        Self {
            id: record.id.clone(),
            date: record.date.clone(),
            line,
            thread_id: record.thread_id.clone(),
            turn_id: record.turn_id.clone(),
        }
    }

    /// Serialize as compact JSON.
    pub fn to_json(&self) -> String {
        json!({
            "schema_version": INDEX_SCHEMA_VERSION,
            "kind": "journal_key",
            "id": &self.id,
            "date": &self.date,
            "line": self.line,
            "thread_id": &self.thread_id,
            "turn_id": &self.turn_id,
        })
        .to_string()
    }

    /// Parse one key index line.
    pub fn parse(line: &str) -> Result<Self, String> {
        let value: Value =
            serde_json::from_str(line).map_err(|_| "invalid journal key JSON".to_owned())?;
        let object = value
            .as_object()
            .ok_or_else(|| "journal key must be an object".to_owned())?;
        if required_str(object, "kind")? != "journal_key" {
            return Err("index line kind is not journal_key".to_owned());
        }
        let schema = required_u64(object, "schema_version")?;
        if schema != u64::from(INDEX_SCHEMA_VERSION) {
            return Err("unsupported journal key schema_version".to_owned());
        }
        Ok(Self {
            id: required_str(object, "id")?.to_owned(),
            date: required_str(object, "date")?.to_owned(),
            line: usize::try_from(required_u64(object, "line")?)
                .map_err(|_| "line out of range".to_owned())?,
            thread_id: required_str(object, "thread_id")?.to_owned(),
            turn_id: required_str(object, "turn_id")?.to_owned(),
        })
    }
}

/// Complete derived index snapshot (explicit full snapshot API).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivedIndex {
    /// Schema version.
    pub schema_version: u32,
    /// Entry index records.
    pub entries: Vec<EntryIndexRecord>,
    /// Journal index records.
    pub journal: Vec<JournalIndexRecord>,
}

impl Default for DerivedIndex {
    fn default() -> Self {
        Self {
            schema_version: INDEX_SCHEMA_VERSION,
            entries: Vec::new(),
            journal: Vec::new(),
        }
    }
}

impl DerivedIndex {
    /// Build a deterministic sorted derived index.
    pub fn new(mut entries: Vec<EntryIndexRecord>, mut journal: Vec<JournalIndexRecord>) -> Self {
        entries.sort_by(|left, right| (left.category, &left.id).cmp(&(right.category, &right.id)));
        journal.sort_by(|left, right| {
            (&left.date, left.line, &left.id).cmp(&(&right.date, right.line, &right.id))
        });
        Self {
            schema_version: INDEX_SCHEMA_VERSION,
            entries,
            journal,
        }
    }
}

/// Render entry index JSONL text.
pub fn render_entry_index(records: &[EntryIndexRecord]) -> String {
    let mut text = String::new();
    for record in records {
        text.push_str(&record.to_json());
        text.push('\n');
    }
    text
}

/// Parse entry index JSONL text.
pub fn parse_entry_index(text: &str) -> Result<Vec<EntryIndexRecord>, String> {
    let mut records = Vec::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        records.push(EntryIndexRecord::parse(line)?);
    }
    Ok(records)
}

/// Render one day's derived journal index JSONL text.
pub fn render_journal_day_index(records: &[JournalIndexRecord]) -> String {
    let mut text = String::new();
    for record in records {
        text.push_str(&record.to_json());
        text.push('\n');
    }
    text
}

/// Parse one day's derived journal index JSONL text.
pub fn parse_journal_day_index(text: &str) -> Result<Vec<JournalIndexRecord>, String> {
    let mut records = Vec::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        records.push(JournalIndexRecord::parse(line)?);
    }
    Ok(records)
}

/// Render per-day journal key index JSONL text.
pub fn render_journal_day_keys(records: &[JournalIndexRecord]) -> String {
    let mut text = String::new();
    for record in records {
        text.push_str(
            &JournalKeyRecord {
                id: record.id.clone(),
                date: record.date.clone(),
                line: record.line,
                thread_id: record.thread_id.clone(),
                turn_id: record.turn_id.clone(),
            }
            .to_json(),
        );
        text.push('\n');
    }
    text
}

/// Parse per-day journal key index JSONL text.
pub fn parse_journal_day_keys(text: &str) -> Result<Vec<JournalKeyRecord>, String> {
    let mut records = Vec::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        records.push(JournalKeyRecord::parse(line)?);
    }
    Ok(records)
}

/// Render a complete derived index from an explicit snapshot (used by tests or
/// callers that want all records in memory).
pub fn render_full_index(index: &DerivedIndex) -> MemoryResult<Vec<(String, String)>> {
    let manifest = IndexManifest::new(
        index.entries.len(),
        index
            .journal
            .iter()
            .map(|record| record.date.clone())
            .collect::<Vec<_>>(),
    );
    let mut files = vec![
        (
            ENTRY_INDEX_FILE.to_owned(),
            render_entry_index(&index.entries),
        ),
        (INDEX_MANIFEST_FILE.to_owned(), manifest.render()),
    ];
    // Group journal records by date and emit one derived file per day.
    let mut by_date: std::collections::BTreeMap<String, Vec<JournalIndexRecord>> =
        std::collections::BTreeMap::new();
    for record in &index.journal {
        by_date
            .entry(record.date.clone())
            .or_default()
            .push(record.clone());
    }
    for (date, records) in by_date {
        files.push((
            journal_index_file(&date),
            render_journal_day_index(&records),
        ));
    }
    Ok(files)
}

fn required_str<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str, String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing string field {key}"))
}

fn required_u64(object: &Map<String, Value>, key: &str) -> Result<u64, String> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("missing integer field {key}"))
}

fn required_bool(object: &Map<String, Value>, key: &str) -> Result<bool, String> {
    object
        .get(key)
        .and_then(Value::as_bool)
        .ok_or_else(|| format!("missing boolean field {key}"))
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
