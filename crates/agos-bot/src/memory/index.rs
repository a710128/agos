//! Derived text index over memory entry files and daily journal files.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/memory-store.md
//!
//! The index is a derived view only: memory files and journal files remain the
//! source of truth. Index files live under `index/` as UTF-8 text/JSONL and are
//! rebuilt automatically when missing, stale, or corrupt. No embedding or
//! external search dependency is used.

use serde_json::{Map, Value, json};

use crate::memory::entry::{MemoryEntry, MemoryOrigin, MemoryStatus};
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::journal::JournalRecord;
use crate::memory::paths::{MemoryCategory, MemoryPath};

/// Derived index schema version.
pub const INDEX_SCHEMA_VERSION: u32 = 1;
/// Relative path of the derived entry index file.
pub const ENTRY_INDEX_FILE: &str = "index/entries.jsonl";
/// Relative path of the derived journal index file.
pub const JOURNAL_INDEX_FILE: &str = "index/journal.jsonl";
/// Relative path of the derived index manifest.
pub const INDEX_MANIFEST_FILE: &str = "index/manifest.json";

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
    /// Kind.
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

/// Complete derived index snapshot.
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

    /// Render the derived index files (`index/entries.jsonl`,
    /// `index/journal.jsonl`, `index/manifest.json`).
    pub fn render_files(&self) -> MemoryResult<Vec<(String, String)>> {
        let mut entries_text = String::new();
        for record in &self.entries {
            entries_text.push_str(&record.to_json());
            entries_text.push('\n');
        }
        let mut journal_text = String::new();
        for record in &self.journal {
            journal_text.push_str(&record.to_json());
            journal_text.push('\n');
        }
        let manifest = serde_json::to_string_pretty(&json!({
            "schema_version": self.schema_version,
            "entry_count": self.entries.len(),
            "journal_count": self.journal.len(),
        }))
        .map_err(|_| MemoryError::InvalidConfig("failed to render index manifest".to_owned()))?;
        Ok(vec![
            (ENTRY_INDEX_FILE.to_owned(), entries_text),
            (JOURNAL_INDEX_FILE.to_owned(), journal_text),
            (INDEX_MANIFEST_FILE.to_owned(), format!("{manifest}\n")),
        ])
    }

    /// Parse derived index files and verify manifest counts.
    pub fn parse_files(
        entries_text: &str,
        journal_text: &str,
        manifest_text: &str,
    ) -> Result<Self, String> {
        let manifest: Value =
            serde_json::from_str(manifest_text).map_err(|_| "invalid manifest JSON".to_owned())?;
        let object = manifest
            .as_object()
            .ok_or_else(|| "manifest must be an object".to_owned())?;
        let schema = required_u64(object, "schema_version")?;
        if schema != u64::from(INDEX_SCHEMA_VERSION) {
            return Err("unsupported manifest schema_version".to_owned());
        }
        let entry_count = required_u64(object, "entry_count")?;
        let journal_count = required_u64(object, "journal_count")?;
        let mut entries = Vec::new();
        for line in entries_text.lines().filter(|line| !line.trim().is_empty()) {
            entries.push(EntryIndexRecord::parse(line)?);
        }
        let mut journal = Vec::new();
        for line in journal_text.lines().filter(|line| !line.trim().is_empty()) {
            journal.push(JournalIndexRecord::parse(line)?);
        }
        if entries.len() as u64 != entry_count || journal.len() as u64 != journal_count {
            return Err("manifest counts do not match index files".to_owned());
        }
        Ok(Self {
            schema_version: INDEX_SCHEMA_VERSION,
            entries,
            journal,
        })
    }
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
