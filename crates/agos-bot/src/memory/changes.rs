//! Append-only memory change history, logical diffs, and `MemoryChangeBlock` tiers.
//!
//! Spec: docs/architecture/memory-store.md

use crate::memory::config::{DEFAULT_CHANGE_BLOCK_SUMMARY_MAX_CHARS, MemoryConfig};
use crate::memory::fs as memio;
use crate::memory::model::{EntryId, EntryKind, EntryStatus, Page, PagePath, is_valid_date};
use agos_domain::{
    MemoryChangeBlock, MemoryChangeEntry, MemoryChangeOp, MemoryChangePage, MemoryChangeTier,
    SpecialPayload, sanitize_special_text,
};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// File name of the append-only change history.
pub const CHANGES_FILE: &str = "changes.jsonl";
/// Schema version of one change-history line.
pub const CHANGE_SCHEMA_VERSION: u32 = 1;
/// Fixed upper bound for parsed change summaries (generated summaries are bounded by config).
pub const MAX_CHANGE_SUMMARY_CHARS: usize = 4096;

/// Actor that produced one memory change record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChangeActor {
    /// Turn-end collector commit.
    Collector,
    /// Background tidy commit.
    Tidy,
    /// Direct user/offline reconciliation commit.
    User,
}

impl ChangeActor {
    /// Canonical JSON token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Collector => "collector",
            Self::Tidy => "tidy",
            Self::User => "user",
        }
    }

    /// Parse canonical JSON token.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "collector" => Some(Self::Collector),
            "tidy" => Some(Self::Tidy),
            "user" => Some(Self::User),
            _ => None,
        }
    }
}

/// Logical entry/page change operation stored in change history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ChangeOp {
    /// Added entry.
    Added,
    /// Updated/new immutable version.
    Updated,
    /// Old version superseded.
    Superseded,
    /// Merge result.
    Merged,
    /// Archived/removed entry.
    Removed,
}

impl ChangeOp {
    /// Canonical JSON token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Updated => "updated",
            Self::Superseded => "superseded",
            Self::Merged => "merged",
            Self::Removed => "removed",
        }
    }

    /// Parse canonical JSON token.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "added" => Some(Self::Added),
            "updated" => Some(Self::Updated),
            "superseded" => Some(Self::Superseded),
            "merged" => Some(Self::Merged),
            "removed" => Some(Self::Removed),
            _ => None,
        }
    }

    /// Convert to the canonical domain block operation.
    pub const fn to_domain(self) -> MemoryChangeOp {
        match self {
            Self::Added => MemoryChangeOp::Added,
            Self::Updated => MemoryChangeOp::Updated,
            Self::Superseded => MemoryChangeOp::Superseded,
            Self::Merged => MemoryChangeOp::Merged,
            Self::Removed => MemoryChangeOp::Removed,
        }
    }
}

/// Layout operation stored in change history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LayoutOp {
    /// Entry moved between active pages.
    Move,
    /// Page header changed/created.
    Header,
    /// Entry archived into an archive page.
    Archive,
    /// Mechanical/structured shard move.
    Shard,
    /// Semantic gap: no safe diff from this revision onward.
    Gap,
}

impl LayoutOp {
    /// Canonical JSON token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Move => "move",
            Self::Header => "header",
            Self::Archive => "archive",
            Self::Shard => "shard",
            Self::Gap => "gap",
        }
    }

    /// Parse canonical JSON token.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "move" => Some(Self::Move),
            "header" => Some(Self::Header),
            "archive" => Some(Self::Archive),
            "shard" => Some(Self::Shard),
            "gap" => Some(Self::Gap),
            _ => None,
        }
    }
}

/// One logical change entry inside a history record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeEntry {
    /// Operation.
    pub op: ChangeOp,
    /// Logical entry reference.
    pub ref_id: String,
    /// Kind name (`rules`/`facts`/`knowledge`).
    pub kind: String,
    /// Logical page path.
    pub page: String,
    /// Single-line bounded summary.
    pub summary: String,
    /// Optional related logical refs.
    pub related: Vec<String>,
}

impl ChangeEntry {
    fn to_json(&self) -> Value {
        let mut value = json!({
            "op": self.op.as_str(),
            "ref": self.ref_id,
            "kind": self.kind,
            "page": self.page,
            "summary": self.summary,
        });
        if !self.related.is_empty() {
            value["related"] = json!(self.related);
        }
        value
    }

    fn from_json(value: &Value) -> Result<Self, String> {
        let object = strict_object(
            value,
            "change entry",
            &["op", "ref", "kind", "page", "summary"],
            &["related"],
        )?;
        let op_text = require_str(object, "op")?;
        let op =
            ChangeOp::parse(op_text).ok_or_else(|| format!("invalid change op {op_text:?}"))?;
        let ref_id = require_str(object, "ref")?.to_owned();
        validate_ref(&ref_id)?;
        let kind = require_str(object, "kind")?.to_owned();
        if EntryKind::from_name(&kind).is_none() {
            return Err(format!("invalid change kind {kind:?}"));
        }
        let page = require_str(object, "page")?.to_owned();
        validate_page(&page)?;
        let summary = require_str(object, "summary")?.to_owned();
        validate_summary(&summary)?;
        let mut related = Vec::new();
        if let Some(value) = object.get("related") {
            let Value::Array(items) = value else {
                return Err("change related must be an array".to_owned());
            };
            for item in items {
                let Value::String(text) = item else {
                    return Err("change related entries must be strings".to_owned());
                };
                validate_ref(text)?;
                related.push(text.clone());
            }
        }
        Ok(Self {
            op,
            ref_id,
            kind,
            page,
            summary,
            related,
        })
    }
}

/// One logical layout change inside a history record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutChange {
    /// Operation kind.
    pub op: LayoutOp,
    /// Logical page affected (empty for `gap`).
    pub page: String,
    /// Optional source page for moves/shards.
    pub from: Option<String>,
    /// Optional target page for moves/shards.
    pub target: Option<String>,
    /// Optional related entry reference.
    pub ref_id: Option<String>,
    /// Optional kind name.
    pub kind: Option<String>,
    /// Single-line bounded summary.
    pub summary: String,
    /// Header digest for header layout items.
    pub header_digest: Option<String>,
}

impl LayoutChange {
    fn to_json(&self) -> Value {
        let mut map = Map::new();
        map.insert("op".to_owned(), json!(self.op.as_str()));
        map.insert("page".to_owned(), json!(self.page));
        if let Some(from) = &self.from {
            map.insert("from".to_owned(), json!(from));
        }
        if let Some(target) = &self.target {
            map.insert("target".to_owned(), json!(target));
        }
        if let Some(ref_id) = &self.ref_id {
            map.insert("ref".to_owned(), json!(ref_id));
        }
        if let Some(kind) = &self.kind {
            map.insert("kind".to_owned(), json!(kind));
        }
        map.insert("summary".to_owned(), json!(self.summary));
        if let Some(digest) = &self.header_digest {
            map.insert("header_digest".to_owned(), json!(digest));
        }
        Value::Object(map)
    }

    fn from_json(value: &Value) -> Result<Self, String> {
        let object = strict_object(
            value,
            "layout change",
            &["op", "page", "summary"],
            &["from", "target", "ref", "kind", "header_digest"],
        )?;
        let op_text = require_str(object, "op")?;
        let op =
            LayoutOp::parse(op_text).ok_or_else(|| format!("invalid layout op {op_text:?}"))?;
        let page = require_str(object, "page")?.to_owned();
        if op != LayoutOp::Gap || !page.is_empty() {
            validate_page(&page)?;
        }
        let optional_page = |key: &str| -> Result<Option<String>, String> {
            match object.get(key) {
                Some(Value::String(text)) => {
                    validate_page(text)?;
                    Ok(Some(text.clone()))
                }
                Some(_) => Err(format!("layout {key} must be a string")),
                None => Ok(None),
            }
        };
        let ref_id = match object.get("ref") {
            Some(Value::String(text)) => {
                validate_ref(text)?;
                Some(text.clone())
            }
            Some(_) => return Err("layout ref must be a string".to_owned()),
            None => None,
        };
        let kind = match object.get("kind") {
            Some(Value::String(text)) => {
                if EntryKind::from_name(text).is_none() {
                    return Err(format!("invalid layout kind {text:?}"));
                }
                Some(text.clone())
            }
            Some(_) => return Err("layout kind must be a string".to_owned()),
            None => None,
        };
        let summary = require_str(object, "summary")?.to_owned();
        validate_summary(&summary)?;
        let header_digest = match object.get("header_digest") {
            Some(Value::String(text)) => {
                validate_digest(text)?;
                Some(text.clone())
            }
            Some(_) => return Err("layout header_digest must be a string".to_owned()),
            None => None,
        };
        Ok(Self {
            op,
            page,
            from: optional_page("from")?,
            target: optional_page("target")?,
            ref_id,
            kind,
            summary,
            header_digest,
        })
    }
}

/// One persisted `changes.jsonl` revision record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeRecord {
    /// Schema version (always 1).
    pub schema_version: u32,
    /// Target revision (>= 1).
    pub revision: u64,
    /// Previous revision (`revision - 1`).
    pub from_revision: u64,
    /// Producing actor.
    pub actor: ChangeActor,
    /// Record date (`YYYY-MM-DD`).
    pub date: String,
    /// Logical entry/page changes.
    pub changes: Vec<ChangeEntry>,
    /// Layout changes.
    pub layout: Vec<LayoutChange>,
    /// Digest of all logical memory content after this revision.
    pub content_digest: String,
}

impl ChangeRecord {
    /// Whether this record is a semantic gap marker.
    pub fn is_gap(&self) -> bool {
        self.layout.iter().any(|item| item.op == LayoutOp::Gap)
    }

    /// Validate all record fields.
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != CHANGE_SCHEMA_VERSION {
            return Err(format!(
                "change schema_version mismatch: expected {CHANGE_SCHEMA_VERSION}, found {}",
                self.schema_version
            ));
        }
        if self.revision == 0 {
            return Err("change revision must be >= 1".to_owned());
        }
        if self.from_revision + 1 != self.revision {
            return Err("change from_revision must equal revision - 1".to_owned());
        }
        if !is_valid_date(&self.date) {
            return Err(format!("invalid change date {:?}", self.date));
        }
        for entry in &self.changes {
            validate_ref(&entry.ref_id)?;
            if EntryKind::from_name(&entry.kind).is_none() {
                return Err(format!("invalid change kind {:?}", entry.kind));
            }
            validate_page(&entry.page)?;
            validate_summary(&entry.summary)?;
            for related in &entry.related {
                validate_ref(related)?;
            }
        }
        for item in &self.layout {
            if item.op != LayoutOp::Gap || !item.page.is_empty() {
                validate_page(&item.page)?;
            }
            if let Some(from) = &item.from {
                validate_page(from)?;
            }
            if let Some(target) = &item.target {
                validate_page(target)?;
            }
            if let Some(ref_id) = &item.ref_id {
                validate_ref(ref_id)?;
            }
            if let Some(kind) = &item.kind
                && EntryKind::from_name(kind).is_none()
            {
                return Err(format!("invalid layout kind {kind:?}"));
            }
            validate_summary(&item.summary)?;
            if let Some(digest) = &item.header_digest {
                validate_digest(digest)?;
            }
        }
        validate_digest(&self.content_digest)?;
        Ok(())
    }

    /// Encode one compact JSONL line including trailing newline.
    pub fn to_line_string(&self) -> Result<String, String> {
        self.validate()?;
        let value = json!({
            "schema_version": self.schema_version,
            "revision": self.revision,
            "from_revision": self.from_revision,
            "actor": self.actor.as_str(),
            "date": self.date,
            "changes": self.changes.iter().map(ChangeEntry::to_json).collect::<Vec<_>>(),
            "layout": self.layout.iter().map(LayoutChange::to_json).collect::<Vec<_>>(),
            "content_digest": self.content_digest,
        });
        let mut line = serde_json::to_string(&value).map_err(|error| error.to_string())?;
        line.push('\n');
        Ok(line)
    }

    /// Parse one JSONL line (line ending optional).
    pub fn from_line_str(line: &str) -> Result<Self, String> {
        let line = line.strip_suffix('\n').unwrap_or(line);
        let value: Value = serde_json::from_str(line).map_err(|error| error.to_string())?;
        let object = strict_object(
            &value,
            "change record",
            &[
                "schema_version",
                "revision",
                "from_revision",
                "actor",
                "date",
                "changes",
                "layout",
                "content_digest",
            ],
            &[],
        )?;
        let schema_version = object
            .get("schema_version")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| "invalid change schema_version".to_owned())?;
        let revision = object
            .get("revision")
            .and_then(Value::as_u64)
            .ok_or_else(|| "invalid change revision".to_owned())?;
        let from_revision = object
            .get("from_revision")
            .and_then(Value::as_u64)
            .ok_or_else(|| "invalid change from_revision".to_owned())?;
        let actor_text = require_str(object, "actor")?;
        let actor = ChangeActor::parse(actor_text)
            .ok_or_else(|| format!("invalid change actor {actor_text:?}"))?;
        let date = require_str(object, "date")?.to_owned();
        let Value::Array(change_values) = object.get("changes").expect("checked") else {
            return Err("change changes must be an array".to_owned());
        };
        let changes = change_values
            .iter()
            .map(ChangeEntry::from_json)
            .collect::<Result<Vec<_>, _>>()?;
        let Value::Array(layout_values) = object.get("layout").expect("checked") else {
            return Err("change layout must be an array".to_owned());
        };
        let layout = layout_values
            .iter()
            .map(LayoutChange::from_json)
            .collect::<Result<Vec<_>, _>>()?;
        let content_digest = require_str(object, "content_digest")?.to_owned();
        let record = Self {
            schema_version,
            revision,
            from_revision,
            actor,
            date,
            changes,
            layout,
            content_digest,
        };
        record.validate()?;
        Ok(record)
    }
}

/// Parsed change history file state.
#[derive(Debug, Clone, Default)]
pub struct LoadedHistory {
    /// Contiguous valid record prefix starting at revision 1.
    pub records: Vec<ChangeRecord>,
    /// Whether the whole file parses contiguously from revision 1.
    pub continuous: bool,
    /// Last parse/continuity diagnostic, if any.
    pub error: Option<String>,
    /// Last line parsed independently (used to detect an already-written gap tail).
    pub last_line: Option<ChangeRecord>,
    /// Whether the file ended with a truncated/incomplete last line before repair.
    pub torn_truncated: bool,
}

/// Parse raw `changes.jsonl` bytes into contiguous history plus tail diagnostics.
pub fn parse_history_bytes(bytes: &[u8]) -> LoadedHistory {
    let text = match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(_) => {
            return LoadedHistory {
                records: Vec::new(),
                continuous: false,
                error: Some("change history is not UTF-8".to_owned()),
                last_line: None,
                torn_truncated: false,
            };
        }
    };
    let mut records = Vec::new();
    let mut continuous = true;
    let mut error = None;
    let mut next_revision = 1_u64;
    let mut last_line = None;
    let mut lines = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        lines.push(line);
    }
    for (index, line) in lines.iter().enumerate() {
        match ChangeRecord::from_line_str(line) {
            Ok(record) => {
                if index + 1 == lines.len() {
                    last_line = Some(record.clone());
                }
                if continuous {
                    if record.revision == next_revision
                        && record.from_revision + 1 == record.revision
                    {
                        records.push(record);
                        next_revision += 1;
                    } else {
                        continuous = false;
                        error = Some(format!(
                            "change history revision gap at line {}: expected revision {next_revision}, found {}",
                            index + 1,
                            record.revision
                        ));
                    }
                }
            }
            Err(parse_error) => {
                if continuous {
                    continuous = false;
                    error = Some(format!("change history line {}: {parse_error}", index + 1));
                }
            }
        }
    }
    LoadedHistory {
        records,
        continuous,
        error,
        last_line,
        torn_truncated: false,
    }
}

/// Load and parse `changes.jsonl` from a memory root.
pub fn load_history(memory_root: &std::path::Path) -> Result<LoadedHistory, memio::FsError> {
    let Some(bytes) = memio::read_bytes(memory_root, CHANGES_FILE)? else {
        return Ok(LoadedHistory {
            continuous: true,
            ..LoadedHistory::default()
        });
    };
    Ok(parse_history_bytes(&bytes))
}

/// Digest over the canonical logical index (pages and entries, sorted).
pub fn logical_index_digest(index: &LogicalIndex) -> String {
    let mut bytes = Vec::new();
    for (path, page) in &index.pages {
        bytes.extend_from_slice(b"page\0");
        bytes.extend_from_slice(path.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(page.kind.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(page.header_digest.as_bytes());
        bytes.push(0);
    }
    for (ref_id, entry) in &index.entries {
        bytes.extend_from_slice(b"entry\0");
        bytes.extend_from_slice(ref_id.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(entry.kind.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(entry.status.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(entry.page.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(entry.summary.as_bytes());
        bytes.push(0);
    }
    memio::content_hash(&bytes)
}

/// Digest over all logical memory content with an explicit summary bound.
pub fn content_digest_with_limit(
    pages: &BTreeMap<PagePath, Arc<Page>>,
    summary_max_chars: usize,
) -> String {
    let index = logical_index_from_pages(pages, summary_max_chars);
    logical_index_digest(&index)
}

/// Digest over all logical memory content (default summary bound).
pub fn content_digest(pages: &BTreeMap<PagePath, Arc<Page>>) -> String {
    content_digest_with_limit(pages, DEFAULT_CHANGE_BLOCK_SUMMARY_MAX_CHARS)
}

/// Summary text truncated to a bounded single line.
pub fn bounded_summary(text: &str, max_chars: usize) -> String {
    let cleaned: String = text
        .chars()
        .map(|ch| match ch {
            '\n' | '\r' | '\t' => ' ',
            other if other.is_control() => ' ',
            other => other,
        })
        .collect();
    let single = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    if single.is_empty() {
        return "unchanged".to_owned();
    }
    let escaped = sanitize_special_text(&single);
    let limit = max_chars.clamp(1, MAX_CHANGE_SUMMARY_CHARS);
    let truncated: String = escaped.chars().take(limit).collect();
    truncated
}

/// Logical entry state reconstructed from change history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalEntry {
    /// Kind name.
    pub kind: String,
    /// Status (`active`/`superseded`).
    pub status: String,
    /// Logical page.
    pub page: String,
    /// Bounded summary.
    pub summary: String,
}

/// Logical page state reconstructed from change history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalPage {
    /// Kind name.
    pub kind: String,
    /// Header digest.
    pub header_digest: String,
    /// Bounded header summary.
    pub header_summary: String,
}

/// Logical index folded from change history (or built from current pages).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogicalIndex {
    /// Pages keyed by logical path.
    pub pages: BTreeMap<String, LogicalPage>,
    /// Entries keyed by logical ref.
    pub entries: BTreeMap<String, LogicalEntry>,
}

/// Build the logical index from active pages.
pub fn logical_index_from_pages(
    pages: &BTreeMap<PagePath, Arc<Page>>,
    summary_max_chars: usize,
) -> LogicalIndex {
    let mut index = LogicalIndex::default();
    for (path, page) in pages {
        if path.is_archive() {
            continue;
        }
        index.pages.insert(
            path.as_str().to_owned(),
            LogicalPage {
                kind: path.kind().dir_name().to_owned(),
                header_digest: memio::content_hash(page.header.as_bytes()),
                header_summary: bounded_summary(&page.header, summary_max_chars),
            },
        );
        for entry in &page.entries {
            index.entries.insert(
                entry.id.to_string(),
                LogicalEntry {
                    kind: entry.id.kind.dir_name().to_owned(),
                    status: entry.status.as_str().to_owned(),
                    page: path.as_str().to_owned(),
                    summary: bounded_summary(entry.summary(), summary_max_chars),
                },
            );
        }
    }
    index
}

fn seed_logical_index(summary_max_chars: usize) -> Option<LogicalIndex> {
    let mut index = LogicalIndex::default();
    for path in ["rules.md", "facts.md", "knowledge.md"] {
        let parsed = PagePath::parse(path).ok()?;
        let header = Page::empty(parsed).header;
        index.pages.insert(
            path.to_owned(),
            LogicalPage {
                kind: EntryKind::from_name(path.trim_end_matches(".md"))?
                    .dir_name()
                    .to_owned(),
                header_digest: memio::content_hash(header.as_bytes()),
                header_summary: bounded_summary(&header, summary_max_chars),
            },
        );
    }
    Some(index)
}

fn apply_record_to_index(index: &mut LogicalIndex, record: &ChangeRecord) -> bool {
    if record.is_gap() {
        return false;
    }
    for entry in &record.changes {
        match entry.op {
            ChangeOp::Added | ChangeOp::Updated | ChangeOp::Merged => {
                index.entries.insert(
                    entry.ref_id.clone(),
                    LogicalEntry {
                        kind: entry.kind.clone(),
                        status: "active".to_owned(),
                        page: entry.page.clone(),
                        summary: entry.summary.clone(),
                    },
                );
            }
            ChangeOp::Superseded => {
                if let Some(existing) = index.entries.get_mut(&entry.ref_id) {
                    existing.status = "superseded".to_owned();
                } else {
                    index.entries.insert(
                        entry.ref_id.clone(),
                        LogicalEntry {
                            kind: entry.kind.clone(),
                            status: "superseded".to_owned(),
                            page: entry.page.clone(),
                            summary: entry.summary.clone(),
                        },
                    );
                }
            }
            ChangeOp::Removed => {
                index.entries.remove(&entry.ref_id);
            }
        }
    }
    for item in &record.layout {
        match item.op {
            LayoutOp::Header => {
                let kind = item
                    .kind
                    .clone()
                    .or_else(|| {
                        PagePath::parse(&item.page)
                            .ok()
                            .map(|p| p.kind().dir_name().to_owned())
                    })
                    .unwrap_or_else(|| "facts".to_owned());
                if let Some(digest) = &item.header_digest {
                    index.pages.insert(
                        item.page.clone(),
                        LogicalPage {
                            kind,
                            header_digest: digest.clone(),
                            header_summary: item.summary.clone(),
                        },
                    );
                }
            }
            LayoutOp::Move | LayoutOp::Shard => {
                if let Some(target) = &item.target
                    && let Some(entry_ref) = &item.ref_id
                    && let Some(entry) = index.entries.get_mut(entry_ref)
                {
                    entry.page = target.clone();
                }
            }
            LayoutOp::Archive => {
                if let Some(ref_id) = &item.ref_id {
                    index.entries.remove(ref_id);
                }
            }
            LayoutOp::Gap => return false,
        }
    }
    true
}

/// Fold all change records into a logical index; returns `None` for gap records.
pub fn fold_logical_index(
    records: &[ChangeRecord],
    summary_max_chars: usize,
) -> Option<LogicalIndex> {
    let mut index = seed_logical_index(summary_max_chars)?;
    for record in records {
        if !apply_record_to_index(&mut index, record) {
            return None;
        }
    }
    Some(index)
}

/// Result of validating the per-revision logical content digest chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryDigestStatus {
    /// All records verified without gaps.
    Valid,
    /// Prefix before a semantic gap record verified, but history cannot be
    /// fully reconstructed across the gap for safe logical diffs.
    Gap,
    /// A record failed digest/schema validation.
    Invalid,
}

/// Inspect the per-revision logical content digest chain.
pub fn history_digest_status(
    records: &[ChangeRecord],
    summary_max_chars: usize,
) -> HistoryDigestStatus {
    let Some(mut index) = seed_logical_index(summary_max_chars) else {
        return HistoryDigestStatus::Invalid;
    };
    for record in records {
        if record.is_gap() {
            return HistoryDigestStatus::Gap;
        }
        if !apply_record_to_index(&mut index, record) {
            return HistoryDigestStatus::Invalid;
        }
        if logical_index_digest(&index) != record.content_digest {
            return HistoryDigestStatus::Invalid;
        }
    }
    HistoryDigestStatus::Valid
}

/// Verify the per-revision logical content digest chain; histories containing
/// a semantic gap are not fully verifiable and return false.
pub fn validate_history_digests(records: &[ChangeRecord], summary_max_chars: usize) -> bool {
    history_digest_status(records, summary_max_chars) == HistoryDigestStatus::Valid
}

/// Generate a reconciliation record from an expected index and current index.
#[allow(clippy::too_many_arguments)]
pub fn reconciliation_record(
    expected: &LogicalIndex,
    current: &LogicalIndex,
    actor: ChangeActor,
    date: String,
    revision: u64,
    content_digest: String,
    summary_max_chars: usize,
) -> Option<ChangeRecord> {
    let mut changes = Vec::new();
    let mut refs: BTreeSet<String> = expected
        .entries
        .keys()
        .chain(current.entries.keys())
        .cloned()
        .collect();
    for ref_id in std::mem::take(&mut refs) {
        match (expected.entries.get(&ref_id), current.entries.get(&ref_id)) {
            (None, Some(after)) => changes.push(ChangeEntry {
                op: ChangeOp::Added,
                ref_id,
                kind: after.kind.clone(),
                page: after.page.clone(),
                summary: bounded_summary(&after.summary, summary_max_chars),
                related: Vec::new(),
            }),
            (Some(_), None) => {
                let before = expected.entries.get(&ref_id).expect("checked");
                changes.push(ChangeEntry {
                    op: ChangeOp::Removed,
                    ref_id,
                    kind: before.kind.clone(),
                    page: before.page.clone(),
                    summary: bounded_summary(&before.summary, summary_max_chars),
                    related: Vec::new(),
                });
            }
            (Some(before), Some(after)) => {
                if before.status != after.status {
                    let op = if after.status == "superseded" {
                        ChangeOp::Superseded
                    } else {
                        ChangeOp::Updated
                    };
                    changes.push(ChangeEntry {
                        op,
                        ref_id,
                        kind: after.kind.clone(),
                        page: after.page.clone(),
                        summary: bounded_summary(&after.summary, summary_max_chars),
                        related: Vec::new(),
                    });
                } else if before.page != after.page
                    || before.kind != after.kind
                    || before.summary != after.summary
                    || before.status != after.status
                {
                    changes.push(ChangeEntry {
                        op: ChangeOp::Updated,
                        ref_id,
                        kind: after.kind.clone(),
                        page: after.page.clone(),
                        summary: bounded_summary(&after.summary, summary_max_chars),
                        related: Vec::new(),
                    });
                }
            }
            (None, None) => {}
        }
    }
    let mut layout = Vec::new();
    let mut pages: BTreeSet<String> = expected
        .pages
        .keys()
        .chain(current.pages.keys())
        .cloned()
        .collect();
    for page in std::mem::take(&mut pages) {
        match (expected.pages.get(&page), current.pages.get(&page)) {
            (None, Some(after)) => layout.push(LayoutChange {
                op: LayoutOp::Header,
                page,
                from: None,
                target: None,
                ref_id: None,
                kind: Some(after.kind.clone()),
                summary: bounded_summary(
                    &format!("page created: {}", after.header_summary),
                    summary_max_chars,
                ),
                header_digest: Some(after.header_digest.clone()),
            }),
            (Some(before), Some(after)) => {
                if before.header_digest != after.header_digest {
                    layout.push(LayoutChange {
                        op: LayoutOp::Header,
                        page,
                        from: None,
                        target: None,
                        ref_id: None,
                        kind: Some(after.kind.clone()),
                        summary: bounded_summary(
                            &format!("header updated: {}", after.header_summary),
                            summary_max_chars,
                        ),
                        header_digest: Some(after.header_digest.clone()),
                    });
                }
            }
            (Some(_), None) => layout.push(LayoutChange {
                op: LayoutOp::Gap,
                page: String::new(),
                from: None,
                target: None,
                ref_id: None,
                kind: None,
                summary: bounded_summary("logical page removed", summary_max_chars),
                header_digest: None,
            }),
            (None, None) => {}
        }
    }
    sort_changes(&mut changes);
    sort_layout(&mut layout);
    if changes.is_empty() && layout.is_empty() {
        return None;
    }
    Some(ChangeRecord {
        schema_version: CHANGE_SCHEMA_VERSION,
        revision,
        from_revision: revision - 1,
        actor,
        date,
        changes,
        layout,
        content_digest,
    })
}

/// Build a semantic gap record that never fabricates entry-level diffs.
pub fn gap_record(
    revision: u64,
    actor: ChangeActor,
    date: String,
    content_digest: String,
    summary_max_chars: usize,
    reason: &str,
) -> ChangeRecord {
    ChangeRecord {
        schema_version: CHANGE_SCHEMA_VERSION,
        revision,
        from_revision: revision - 1,
        actor,
        date,
        changes: Vec::new(),
        layout: vec![LayoutChange {
            op: LayoutOp::Gap,
            page: String::new(),
            from: None,
            target: None,
            ref_id: None,
            kind: None,
            summary: bounded_summary(
                &format!(
                    "history gap ({}): earlier memory may be stale; re-read memory",
                    reason
                ),
                summary_max_chars,
            ),
            header_digest: None,
        }],
        content_digest,
    }
}

/// One explicit move operation hint gathered while planning a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveHint {
    /// Logical entry reference.
    pub ref_id: String,
    /// Kind name.
    pub kind: String,
    /// Source logical page.
    pub from: String,
    /// Target logical page.
    pub target: String,
    /// Entry summary captured before the move.
    pub summary: String,
}

/// Operation hints gathered while planning a batch (classification for new refs).
#[derive(Debug, Clone, Default)]
pub struct ChangeHints {
    /// Hints for newly created refs.
    pub new_refs: BTreeMap<String, ChangeOp>,
    /// Explicit move operations applied in the batch.
    pub moves: Vec<MoveHint>,
}

/// Diff before/after active pages into one change record and encoded line bytes.
#[allow(clippy::too_many_arguments)]
pub fn diff_change_record(
    before_pages: &BTreeMap<PagePath, Arc<Page>>,
    after_pages: &BTreeMap<PagePath, Arc<Page>>,
    hints: &ChangeHints,
    actor: ChangeActor,
    date: String,
    revision: u64,
    summary_max_chars: usize,
) -> Option<(ChangeRecord, Vec<u8>)> {
    let before = logical_index_from_pages(before_pages, summary_max_chars);
    let after = logical_index_from_pages(after_pages, summary_max_chars);
    let mut changes = Vec::new();
    let mut refs: BTreeSet<String> = before
        .entries
        .keys()
        .chain(after.entries.keys())
        .cloned()
        .collect();
    for ref_id in std::mem::take(&mut refs) {
        match (before.entries.get(&ref_id), after.entries.get(&ref_id)) {
            (None, Some(entry)) => {
                let op = hints
                    .new_refs
                    .get(&ref_id)
                    .copied()
                    .unwrap_or(ChangeOp::Added);
                changes.push(ChangeEntry {
                    op,
                    ref_id,
                    kind: entry.kind.clone(),
                    page: entry.page.clone(),
                    summary: bounded_summary(&entry.summary, summary_max_chars),
                    related: Vec::new(),
                });
            }
            (Some(entry), None) => {
                changes.push(ChangeEntry {
                    op: ChangeOp::Removed,
                    ref_id,
                    kind: entry.kind.clone(),
                    page: entry.page.clone(),
                    summary: bounded_summary(&entry.summary, summary_max_chars),
                    related: Vec::new(),
                });
            }
            (Some(old), Some(new)) => {
                if old.status != new.status {
                    if new.status == "superseded" {
                        let related = superseding_ref(after_pages, &ref_id);
                        changes.push(ChangeEntry {
                            op: ChangeOp::Superseded,
                            ref_id,
                            kind: old.kind.clone(),
                            page: old.page.clone(),
                            summary: bounded_summary(&old.summary, summary_max_chars),
                            related,
                        });
                    } else {
                        changes.push(ChangeEntry {
                            op: ChangeOp::Updated,
                            ref_id,
                            kind: new.kind.clone(),
                            page: new.page.clone(),
                            summary: bounded_summary(&new.summary, summary_max_chars),
                            related: Vec::new(),
                        });
                    }
                } else if old.page != new.page || old.kind != new.kind || old.summary != new.summary
                {
                    changes.push(ChangeEntry {
                        op: ChangeOp::Updated,
                        ref_id,
                        kind: new.kind.clone(),
                        page: new.page.clone(),
                        summary: bounded_summary(&new.summary, summary_max_chars),
                        related: Vec::new(),
                    });
                }
            }
            (None, None) => {}
        }
    }
    let mut layout = Vec::new();
    // Header changes and page creation.
    let mut pages: BTreeSet<String> = before
        .pages
        .keys()
        .chain(after.pages.keys())
        .cloned()
        .collect();
    for page in std::mem::take(&mut pages) {
        match (before.pages.get(&page), after.pages.get(&page)) {
            (None, Some(after)) => layout.push(LayoutChange {
                op: LayoutOp::Header,
                page: page.clone(),
                from: None,
                target: None,
                ref_id: None,
                kind: Some(after.kind.clone()),
                summary: bounded_summary(
                    &format!("page created: {}", after.header_summary),
                    summary_max_chars,
                ),
                header_digest: Some(after.header_digest.clone()),
            }),
            (Some(old), Some(new)) => {
                if old.header_digest != new.header_digest {
                    layout.push(LayoutChange {
                        op: LayoutOp::Header,
                        page: page.clone(),
                        from: None,
                        target: None,
                        ref_id: None,
                        kind: Some(new.kind.clone()),
                        summary: bounded_summary(
                            &format!("header updated: {}", new.header_summary),
                            summary_max_chars,
                        ),
                        header_digest: Some(new.header_digest.clone()),
                    });
                }
            }
            (Some(_), None) => layout.push(LayoutChange {
                op: LayoutOp::Gap,
                page: String::new(),
                from: None,
                target: None,
                ref_id: None,
                kind: None,
                summary: bounded_summary("logical page removed", summary_max_chars),
                header_digest: None,
            }),
            (None, None) => {}
        }
    }
    // Moves and shrinks.
    for (ref_id, old) in &before.entries {
        let Some(new) = after.entries.get(ref_id) else {
            // Archived entries: record archive layout when present in an archive page.
            if let Some((archive_page, entry)) = find_archived_entry(after_pages, ref_id) {
                layout.push(LayoutChange {
                    op: LayoutOp::Archive,
                    page: archive_page,
                    from: Some(old.page.clone()),
                    target: None,
                    ref_id: Some(ref_id.clone()),
                    kind: Some(old.kind.clone()),
                    summary: bounded_summary(&entry, summary_max_chars),
                    header_digest: None,
                });
            }
            continue;
        };
        if old.page != new.page {
            layout.push(LayoutChange {
                op: LayoutOp::Move,
                page: new.page.clone(),
                from: Some(old.page.clone()),
                target: Some(new.page.clone()),
                ref_id: Some(ref_id.clone()),
                kind: Some(new.kind.clone()),
                summary: bounded_summary(&new.summary, summary_max_chars),
                header_digest: None,
            });
            if is_mechanical_shard_target(&old.page, &new.page) {
                layout.push(LayoutChange {
                    op: LayoutOp::Shard,
                    page: old.page.clone(),
                    from: Some(old.page.clone()),
                    target: Some(new.page.clone()),
                    ref_id: Some(ref_id.clone()),
                    kind: Some(new.kind.clone()),
                    summary: bounded_summary(&new.summary, summary_max_chars),
                    header_digest: None,
                });
            }
        }
    }
    // Include explicit move/shard hints even when the moved entry was added in
    // the same batch (for example mechanical shard safety-valve commits).
    for hint in &hints.moves {
        let already = layout.iter().any(|item| {
            item.op == LayoutOp::Move
                && item.ref_id.as_deref() == Some(hint.ref_id.as_str())
                && item.from.as_deref() == Some(hint.from.as_str())
                && item.target.as_deref() == Some(hint.target.as_str())
        });
        if !already {
            layout.push(LayoutChange {
                op: LayoutOp::Move,
                page: hint.target.clone(),
                from: Some(hint.from.clone()),
                target: Some(hint.target.clone()),
                ref_id: Some(hint.ref_id.clone()),
                kind: Some(hint.kind.clone()),
                summary: bounded_summary(&hint.summary, summary_max_chars),
                header_digest: None,
            });
        }
        if is_mechanical_shard_target(&hint.from, &hint.target) {
            let shard_exists = layout.iter().any(|item| {
                item.op == LayoutOp::Shard
                    && item.ref_id.as_deref() == Some(hint.ref_id.as_str())
                    && item.target.as_deref() == Some(hint.target.as_str())
            });
            if !shard_exists {
                layout.push(LayoutChange {
                    op: LayoutOp::Shard,
                    page: hint.from.clone(),
                    from: Some(hint.from.clone()),
                    target: Some(hint.target.clone()),
                    ref_id: Some(hint.ref_id.clone()),
                    kind: Some(hint.kind.clone()),
                    summary: bounded_summary(&hint.summary, summary_max_chars),
                    header_digest: None,
                });
            }
        }
    }
    sort_changes(&mut changes);
    sort_layout(&mut layout);
    if changes.is_empty() && layout.is_empty() {
        return None;
    }
    let digest = logical_index_digest(&after);
    let record = ChangeRecord {
        schema_version: CHANGE_SCHEMA_VERSION,
        revision,
        from_revision: revision - 1,
        actor,
        date,
        changes,
        layout,
        content_digest: digest,
    };
    let line = record.to_line_string().ok()?;
    Some((record, line.into_bytes()))
}

fn superseding_ref(pages: &BTreeMap<PagePath, Arc<Page>>, ref_id: &str) -> Vec<String> {
    let Some(id) = EntryId::parse(ref_id) else {
        return Vec::new();
    };
    for page in pages.values() {
        if page.path.is_archive() {
            continue;
        }
        if let Some(entry) = page.entries.iter().find(|entry| entry.id == id)
            && let Some(next) = &entry.superseded_by
        {
            return vec![next.to_string()];
        }
    }
    Vec::new()
}

fn find_archived_entry(
    pages: &BTreeMap<PagePath, Arc<Page>>,
    ref_id: &str,
) -> Option<(String, String)> {
    let id = EntryId::parse(ref_id)?;
    for (path, page) in pages {
        if !path.is_archive() {
            continue;
        }
        if let Some(entry) = page.entries.iter().find(|entry| entry.id == id) {
            return Some((path.as_str().to_owned(), entry.summary().to_owned()));
        }
    }
    None
}

fn is_mechanical_shard_target(from: &str, target: &str) -> bool {
    let stem = from.strip_suffix(".md").unwrap_or(from);
    let Some(rest) = target.strip_prefix(&format!("{stem}/part-")) else {
        return false;
    };
    let Some(number) = rest.strip_suffix(".md") else {
        return false;
    };
    !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
}

fn sort_changes(changes: &mut [ChangeEntry]) {
    changes.sort_by(|left, right| {
        (
            left.page.as_str(),
            left.ref_id.as_str(),
            left.op.as_str(),
            left.summary.as_str(),
        )
            .cmp(&(
                right.page.as_str(),
                right.ref_id.as_str(),
                right.op.as_str(),
                right.summary.as_str(),
            ))
    });
}

fn sort_layout(layout: &mut [LayoutChange]) {
    layout.sort_by(|left, right| {
        (
            left.page.as_str(),
            left.op.as_str(),
            left.from.as_deref().unwrap_or(""),
            left.target.as_deref().unwrap_or(""),
            left.ref_id.as_deref().unwrap_or(""),
            left.summary.as_str(),
        )
            .cmp(&(
                right.page.as_str(),
                right.op.as_str(),
                right.from.as_deref().unwrap_or(""),
                right.target.as_deref().unwrap_or(""),
                right.ref_id.as_deref().unwrap_or(""),
                right.summary.as_str(),
            ))
    });
}

#[derive(Debug, Clone)]
struct NetEntry {
    created: Option<ChangeOp>,
    latest: ChangeEntry,
    superseded: bool,
    removed: bool,
}

/// Build a `MemoryChangeBlock` for `(from_revision, to_revision]`.
#[allow(clippy::too_many_arguments)]
pub fn build_memory_change_block(
    records: &[ChangeRecord],
    history_continuous: bool,
    digest_matches: bool,
    current_revision: u64,
    config: &MemoryConfig,
    from_revision: u64,
    to_revision: u64,
) -> Option<MemoryChangeBlock> {
    if from_revision >= to_revision || to_revision > current_revision {
        return None;
    }
    let invalidated = |reason: &str| MemoryChangeBlock {
        from_revision,
        to_revision,
        tier: MemoryChangeTier::Invalidated,
        changes: Vec::new(),
        pages: Vec::new(),
        summary: Some(bounded_summary(
            &format!(
                "memory changed since last sync ({reason}); re-read the memory index or search memory."
            ),
            config.change_block_summary_max_chars,
        )),
    };
    if !history_continuous || !digest_matches {
        return Some(invalidated("change history unavailable"));
    }
    if records.iter().any(|record| record.is_gap()) {
        return Some(invalidated("semantic gap in change history"));
    }
    let expected = (to_revision - from_revision) as usize;
    let interval: Vec<&ChangeRecord> = records
        .iter()
        .filter(|record| record.revision > from_revision && record.revision <= to_revision)
        .collect();
    if interval.len() != expected {
        return Some(invalidated("change history gap"));
    }
    for (offset, record) in interval.iter().enumerate() {
        let expected_rev = from_revision + 1 + offset as u64;
        if record.revision != expected_rev || record.from_revision + 1 != record.revision {
            return Some(invalidated("change history discontinuity"));
        }
        if record.validate().is_err() {
            return Some(invalidated("change history corrupt"));
        }
        if record.is_gap() {
            return Some(invalidated("semantic gap record"));
        }
    }
    let (changes, layout_pages) =
        net_interval_diff(&interval, config.change_block_summary_max_chars);
    let mut changed_pages: BTreeSet<String> = layout_pages;
    for entry in &changes {
        changed_pages.insert(entry.page.clone());
    }
    if !changes.is_empty() {
        let details = MemoryChangeBlock {
            from_revision,
            to_revision,
            tier: MemoryChangeTier::Details,
            changes: changes
                .iter()
                .map(|entry| MemoryChangeEntry {
                    op: entry.op.to_domain(),
                    ref_id: entry.ref_id.clone(),
                    kind: entry.kind.clone(),
                    page: entry.page.clone(),
                    summary: bounded_summary(&entry.summary, config.change_block_summary_max_chars),
                    related: entry.related.clone(),
                })
                .collect(),
            pages: Vec::new(),
            summary: None,
        };
        let details = match SpecialPayload::MemoryChange(details).sanitize_markers() {
            SpecialPayload::MemoryChange(clean) => clean,
            _ => return Some(invalidated("change size exceeds thresholds")),
        };
        let bytes = serde_json::to_vec(&details)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        if details.changes.len() <= config.change_block_detail_max_entries
            && bytes <= config.change_block_max_bytes
        {
            return Some(details);
        }
    }
    if !changed_pages.is_empty() {
        let pages: Vec<MemoryChangePage> = changed_pages
            .iter()
            .map(|page| MemoryChangePage {
                page: page.clone(),
                kind: page_kind_for(page),
                summary: page_change_summary(page, &changes, &interval, config),
            })
            .collect();
        let summary = bounded_summary(
            &format!("{} logical page(s) changed", pages.len()),
            config.change_block_summary_max_chars,
        );
        let files = MemoryChangeBlock {
            from_revision,
            to_revision,
            tier: MemoryChangeTier::Files,
            changes: Vec::new(),
            pages,
            summary: Some(summary),
        };
        let files = match SpecialPayload::MemoryChange(files).sanitize_markers() {
            SpecialPayload::MemoryChange(clean) => clean,
            _ => return Some(invalidated("change size exceeds thresholds")),
        };
        let bytes = serde_json::to_vec(&files)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        if files.pages.len() <= config.change_block_file_list_max_pages
            && bytes <= config.change_block_max_bytes
        {
            return Some(files);
        }
    }
    Some(invalidated("change size exceeds thresholds"))
}

fn net_interval_diff(
    interval: &[&ChangeRecord],
    summary_max_chars: usize,
) -> (Vec<ChangeEntry>, BTreeSet<String>) {
    let mut entries: BTreeMap<String, NetEntry> = BTreeMap::new();
    let mut layout_pages = BTreeSet::new();
    for record in interval {
        for change in &record.changes {
            let net = entries
                .entry(change.ref_id.clone())
                .or_insert_with(|| NetEntry {
                    created: None,
                    latest: change.clone(),
                    superseded: false,
                    removed: false,
                });
            match change.op {
                ChangeOp::Added | ChangeOp::Updated | ChangeOp::Merged => {
                    if net.created.is_none() {
                        net.created = Some(change.op);
                    }
                    net.latest = change.clone();
                    net.removed = false;
                }
                ChangeOp::Superseded => {
                    net.superseded = true;
                    if net.latest.ref_id.is_empty() {
                        net.latest = change.clone();
                    } else {
                        net.latest.related = merge_related(&net.latest.related, &change.related);
                    }
                }
                ChangeOp::Removed => {
                    net.removed = true;
                    net.latest = change.clone();
                }
            }
        }
        for item in &record.layout {
            match item.op {
                LayoutOp::Header | LayoutOp::Move | LayoutOp::Shard => {
                    if !item.page.is_empty() {
                        layout_pages.insert(item.page.clone());
                    }
                    if let Some(target) = &item.target {
                        layout_pages.insert(target.clone());
                    }
                    if let Some(from) = &item.from {
                        layout_pages.insert(from.clone());
                    }
                    if let Some(ref_id) = &item.ref_id
                        && let Some(net) = entries.get_mut(ref_id)
                        && item.op != LayoutOp::Header
                    {
                        let _ = net;
                    }
                }
                LayoutOp::Archive => {
                    if !item.page.is_empty() {
                        layout_pages.insert(item.page.clone());
                    }
                    if let Some(from) = &item.from {
                        layout_pages.insert(from.clone());
                    }
                }
                LayoutOp::Gap => {}
            }
        }
    }
    let mut changes = Vec::new();
    for (ref_id, net) in entries {
        let entry = net.latest;
        if net.removed {
            if net.created.is_some() {
                continue;
            }
            changes.push(ChangeEntry {
                op: ChangeOp::Removed,
                ref_id,
                kind: entry.kind,
                page: entry.page,
                summary: bounded_summary(&entry.summary, summary_max_chars),
                related: entry.related,
            });
            continue;
        }
        if net.superseded && net.created.is_none() {
            changes.push(ChangeEntry {
                op: ChangeOp::Superseded,
                ref_id,
                kind: entry.kind,
                page: entry.page,
                summary: bounded_summary(&entry.summary, summary_max_chars),
                related: entry.related,
            });
            continue;
        }
        if let Some(op) = net.created {
            changes.push(ChangeEntry {
                op,
                ref_id,
                kind: entry.kind,
                page: entry.page,
                summary: bounded_summary(&entry.summary, summary_max_chars),
                related: entry.related,
            });
        } else if net.superseded {
            changes.push(ChangeEntry {
                op: ChangeOp::Superseded,
                ref_id,
                kind: entry.kind,
                page: entry.page,
                summary: bounded_summary(&entry.summary, summary_max_chars),
                related: entry.related,
            });
        }
    }
    sort_changes(&mut changes);
    (changes, layout_pages)
}

fn merge_related(left: &[String], right: &[String]) -> Vec<String> {
    let mut set: BTreeSet<String> = left.iter().cloned().collect();
    set.extend(right.iter().cloned());
    set.into_iter().collect()
}

fn page_kind_for(page: &str) -> String {
    PagePath::parse(page)
        .map(|path| path.kind().dir_name().to_owned())
        .unwrap_or_else(|_| "facts".to_owned())
}

fn page_change_summary(
    page: &str,
    changes: &[ChangeEntry],
    interval: &[&ChangeRecord],
    config: &MemoryConfig,
) -> String {
    let mut parts = Vec::new();
    for entry in changes.iter().filter(|entry| entry.page == page) {
        parts.push(format!("{} {}", entry.ref_id, entry.op.as_str()));
    }
    for record in interval {
        for item in &record.layout {
            if item.page == page
                || item.target.as_deref() == Some(page)
                || item.from.as_deref() == Some(page)
            {
                match item.op {
                    LayoutOp::Header => parts.push("header updated".to_owned()),
                    LayoutOp::Move => parts.push(format!("layout move to {page}")),
                    LayoutOp::Shard => parts.push(format!("shard to {page}")),
                    LayoutOp::Archive => parts.push(format!("archive {page}")),
                    LayoutOp::Gap => {}
                }
            }
        }
    }
    if parts.is_empty() {
        parts.push("updated".to_owned());
    }
    parts.sort();
    parts.dedup();
    bounded_summary(&parts.join("; "), config.change_block_summary_max_chars)
}

fn validate_ref(value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > 128 {
        return Err("change ref must be non-empty and bounded".to_owned());
    }
    if value
        .chars()
        .any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err("change ref must not contain whitespace/control characters".to_owned());
    }
    if let Some(rest) = value.strip_prefix("page:") {
        validate_page(rest)?;
        return Ok(());
    }
    if EntryId::parse(value).is_none() {
        return Err(format!("invalid change ref {value:?}"));
    }
    Ok(())
}

fn validate_page(value: &str) -> Result<(), String> {
    PagePath::parse(value)
        .map(|_| ())
        .map_err(|_| format!("invalid logical change page {value:?}"))
}

fn validate_summary(value: &str) -> Result<(), String> {
    if value.is_empty() || value.chars().count() > MAX_CHANGE_SUMMARY_CHARS {
        return Err("change summary must be non-empty and bounded".to_owned());
    }
    if value.chars().any(|ch| ch.is_control()) {
        return Err("change summary must be a single line".to_owned());
    }
    Ok(())
}

fn validate_digest(value: &str) -> Result<(), String> {
    if value.len() != 16
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err("content_digest must be 16 lowercase hex digits".to_owned());
    }
    Ok(())
}

fn strict_object<'a>(
    value: &'a Value,
    label: &str,
    required: &[&str],
    optional: &[&str],
) -> Result<&'a Map<String, Value>, String> {
    let Value::Object(object) = value else {
        return Err(format!("{label} must be an object"));
    };
    for key in object.keys() {
        if !required.contains(&key.as_str()) && !optional.contains(&key.as_str()) {
            return Err(format!("unknown {label} field {key:?}"));
        }
    }
    for key in required {
        if !object.contains_key(*key) {
            return Err(format!("missing {label} field {key}"));
        }
    }
    Ok(object)
}

fn require_str<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str, String> {
    match object.get(key) {
        Some(Value::String(text)) => Ok(text),
        _ => Err(format!("field {key} must be a string")),
    }
}

/// Extract the actor name for a batch actor.
pub fn actor_for_batch(actor: crate::memory::batch::BatchActor) -> ChangeActor {
    match actor {
        crate::memory::batch::BatchActor::Collector => ChangeActor::Collector,
        crate::memory::batch::BatchActor::Tidy => ChangeActor::Tidy,
        crate::memory::batch::BatchActor::User => ChangeActor::User,
    }
}

/// Validate an entry status token used in logical indices.
pub fn status_is_active(status: &str) -> bool {
    status == EntryStatus::Active.as_str()
}
