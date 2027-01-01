//! Memory entry schema, stable IDs, metadata serialization, and parsing for
//! flat (`rules.md`/`facts.md`) and block (`knowledge.md`/shards) files.
//!
//! Spec: docs/architecture/memory-store.md

use std::fmt;

use serde_json::{Map, Value, json};

use crate::memory::atomic::validate_text_str;
use crate::memory::config::MemoryConfig;
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::paths::{MemoryCategory, MemoryPath, is_valid_date, split_logical_entry_ref};

/// Current entry metadata schema version.
pub const ENTRY_SCHEMA_VERSION: u32 = 1;
/// Metadata comment opening marker inside entry files.
pub const META_OPEN: &str = "<!-- agos-memory-meta: ";
/// Metadata comment closing marker inside entry files.
pub const META_CLOSE: &str = " -->";
/// Maximum number of references/tags stored on one entry.
pub const MAX_ENTRY_LIST_ITEMS: usize = 32;
/// Maximum serialized length of one evidence reference.
pub const MAX_REF_CHARS: usize = 512;
/// Maximum length of one tag.
pub const MAX_TAG_CHARS: usize = 64;

/// Stable entry identifier such as `R-0001`, `K-0001`, or `F-0001`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryId {
    category: MemoryCategory,
    number: u32,
}

impl EntryId {
    /// Construct an ID from a category and positive monotonic number.
    pub fn new(category: MemoryCategory, number: u32) -> MemoryResult<Self> {
        if number == 0 {
            return Err(MemoryError::InvalidEntry(
                "entry id number must be >= 1".to_owned(),
            ));
        }
        Ok(Self { category, number })
    }

    /// Parse a canonical ID (`R-0001`/`K-0001`/`F-0001`, monotonic digits).
    pub fn parse(value: &str) -> MemoryResult<Self> {
        let (prefix, digits) = value.split_once('-').ok_or_else(|| {
            MemoryError::InvalidEntry("entry id must be <prefix>-<digits>".to_owned())
        })?;
        let category = match prefix {
            "R" => MemoryCategory::Rules,
            "K" => MemoryCategory::Knowledge,
            "F" => MemoryCategory::Facts,
            _ => {
                return Err(MemoryError::InvalidEntry(
                    "entry id has an unknown category prefix".to_owned(),
                ));
            }
        };
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(MemoryError::InvalidEntry(
                "entry id digits must be ascii digits".to_owned(),
            ));
        }
        let number = digits
            .parse::<u32>()
            .map_err(|_| MemoryError::InvalidEntry("entry id out of range".to_owned()))?;
        let parsed = Self::new(category, number)?;
        if parsed.to_canonical_string() != value {
            return Err(MemoryError::InvalidEntry(
                "entry id is not in canonical form".to_owned(),
            ));
        }
        Ok(parsed)
    }

    /// Owning memory category.
    pub const fn category(self) -> MemoryCategory {
        self.category
    }

    /// Numeric monotonic portion.
    pub const fn number(self) -> u32 {
        self.number
    }

    /// Canonical string representation.
    pub fn to_canonical_string(self) -> String {
        format!("{}-{:04}", self.category.prefix(), self.number)
    }
}

impl fmt::Display for EntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{:04}", self.category.prefix(), self.number)
    }
}

impl std::str::FromStr for EntryId {
    type Err = MemoryError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

/// Lifecycle status of a memory entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryStatus {
    /// Active memory eligible for injection/search.
    Active,
    /// Replaced by a newer entry.
    Superseded,
    /// Archived after user revocation/forget; retained for traceability.
    Archived,
    /// Retired after user revocation/forget; retained for traceability.
    Retired,
}

impl MemoryStatus {
    /// Canonical snake_case string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Superseded => "superseded",
            Self::Archived => "archived",
            Self::Retired => "retired",
        }
    }

    /// Parse a canonical status string.
    pub fn parse(value: &str) -> MemoryResult<Self> {
        match value {
            "active" => Ok(Self::Active),
            "superseded" => Ok(Self::Superseded),
            "archived" => Ok(Self::Archived),
            "retired" => Ok(Self::Retired),
            _ => Err(MemoryError::InvalidEntry(format!(
                "unsupported entry status {value:?}"
            ))),
        }
    }
}

/// Provenance/origin of a memory entry or mutation actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryOrigin {
    /// User manually authored/confirmed entry.
    User,
    /// Timely turn extraction flow.
    Extract,
    /// Daily tidy maintenance flow.
    Tidy,
}

impl MemoryOrigin {
    /// Canonical snake_case string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Extract => "extract",
            Self::Tidy => "tidy",
        }
    }

    /// Parse a canonical origin string.
    pub fn parse(value: &str) -> MemoryResult<Self> {
        match value {
            "user" => Ok(Self::User),
            "extract" => Ok(Self::Extract),
            "tidy" => Ok(Self::Tidy),
            _ => Err(MemoryError::InvalidEntry(format!(
                "unsupported entry origin {value:?}"
            ))),
        }
    }
}

/// Entry scope (`global` / `project:<id>` / `topic:<name>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryScope {
    /// Global memory shared by all Threads of the Bot.
    Global,
    /// Project-scoped memory.
    Project(String),
    /// Topic-scoped memory.
    Topic(String),
}

impl MemoryScope {
    /// Parse a canonical scope string.
    pub fn parse(value: &str) -> MemoryResult<Self> {
        if value == "global" {
            return Ok(Self::Global);
        }
        let (kind, name) = value.split_once(':').ok_or_else(|| {
            MemoryError::InvalidEntry(
                "scope must be global, project:<id>, or topic:<name>".to_owned(),
            )
        })?;
        validate_scope_name(name)?;
        match kind {
            "project" => Ok(Self::Project(name.to_owned())),
            "topic" => Ok(Self::Topic(name.to_owned())),
            _ => Err(MemoryError::InvalidEntry(format!(
                "unsupported scope kind {kind:?}"
            ))),
        }
    }

    /// Canonical scope string.
    pub fn to_canonical_string(&self) -> String {
        match self {
            Self::Global => "global".to_owned(),
            Self::Project(name) => format!("project:{name}"),
            Self::Topic(name) => format!("topic:{name}"),
        }
    }
}

fn validate_scope_name(name: &str) -> MemoryResult<()> {
    if name.is_empty() || name.chars().count() > 128 {
        return Err(MemoryError::InvalidEntry(
            "scope name length out of range".to_owned(),
        ));
    }
    if name.chars().any(|ch| ch.is_control() || ch.is_whitespace()) {
        return Err(MemoryError::InvalidEntry(
            "scope name contains whitespace/control characters".to_owned(),
        ));
    }
    validate_text_str(name)?;
    Ok(())
}

impl fmt::Display for MemoryScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_canonical_string())
    }
}

/// A complete memory entry with provenance, confirmation, relations, and
/// protection markers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryEntry {
    /// Stable entry ID.
    pub id: EntryId,
    /// Entry date `YYYY-MM-DD`.
    pub date: String,
    /// Lifecycle status.
    pub status: MemoryStatus,
    /// Scope.
    pub scope: MemoryScope,
    /// Origin/provenance actor.
    pub origin: MemoryOrigin,
    /// Source references (`thread:<id>/turn:<id>` etc.).
    pub src: Vec<String>,
    /// Confirmation evidence references.
    pub confirmed: Vec<String>,
    /// Replaced entry ID.
    pub replaces: Option<EntryId>,
    /// Superseded entry ID.
    pub supersedes: Option<EntryId>,
    /// Entry that superseded/replaced this one.
    pub by: Option<EntryId>,
    /// Optional tags.
    pub tags: Vec<String>,
    /// Optional expiry date `YYYY-MM-DD`.
    pub expires: Option<String>,
    /// User-pinned marker.
    pub pinned: bool,
    /// User-manual marker.
    pub user: bool,
    /// Optional title (rendered as knowledge block header).
    pub title: String,
    /// Entry body (single line for rules/facts, multi-line allowed for knowledge).
    pub body: String,
}

impl MemoryEntry {
    /// Whether automatic flows must not overwrite or delete this entry
    /// (INV-MEM-8).
    pub fn is_protected(&self) -> bool {
        self.origin == MemoryOrigin::User || self.pinned || self.user
    }

    /// Normalize derived marker fields (`origin=user` implies `user=true`).
    pub(crate) fn normalize(&mut self) {
        if self.origin == MemoryOrigin::User {
            self.user = true;
        }
    }

    /// Validate schema, evidence references, relations, and size limits.
    pub fn validate(&self, config: &MemoryConfig) -> MemoryResult<()> {
        let category = self.id.category();
        if !is_valid_date(&self.date) {
            return Err(MemoryError::InvalidEntry(
                "entry date must be YYYY-MM-DD".to_owned(),
            ));
        }
        validate_scope_name_for(&self.scope)?;
        validate_ref_list("src", &self.src)?;
        validate_ref_list("confirmed", &self.confirmed)?;
        if self.src.is_empty() {
            return Err(MemoryError::InvalidEntry(
                "entry requires at least one src reference".to_owned(),
            ));
        }
        if self.confirmed.is_empty() {
            return Err(MemoryError::InvalidEntry(
                "entry requires at least one confirmed reference".to_owned(),
            ));
        }
        for relation in [self.replaces, self.supersedes, self.by]
            .into_iter()
            .flatten()
        {
            if relation.category() != category {
                return Err(MemoryError::InvalidEntry(
                    "entry relation must reference the same category".to_owned(),
                ));
            }
            if relation == self.id {
                return Err(MemoryError::InvalidEntry(
                    "entry relation must not reference itself".to_owned(),
                ));
            }
        }
        if let Some(expires) = &self.expires
            && !is_valid_date(expires)
        {
            return Err(MemoryError::InvalidEntry(
                "entry expires must be YYYY-MM-DD".to_owned(),
            ));
        }
        if self.tags.len() > MAX_ENTRY_LIST_ITEMS {
            return Err(MemoryError::InvalidEntry("too many entry tags".to_owned()));
        }
        for tag in &self.tags {
            if tag.is_empty()
                || tag.chars().count() > MAX_TAG_CHARS
                || tag
                    .chars()
                    .any(|ch| ch.is_control() || ch.is_whitespace() || ch == ',')
            {
                return Err(MemoryError::InvalidEntry(
                    "tag format is invalid".to_owned(),
                ));
            }
        }
        validate_text_str(&self.title)?;
        validate_text_str(&self.body)?;
        if self.title.contains('\n') || self.title.contains('\r') {
            return Err(MemoryError::InvalidEntry(
                "entry title must be a single line".to_owned(),
            ));
        }
        if self.title.contains(META_OPEN) || self.body.contains(META_OPEN) {
            return Err(MemoryError::InvalidEntry(
                "entry text must not contain the metadata marker".to_owned(),
            ));
        }
        if self.body.is_empty() {
            return Err(MemoryError::InvalidEntry(
                "entry body must not be empty".to_owned(),
            ));
        }
        match category {
            MemoryCategory::Rules | MemoryCategory::Facts => {
                if self.body.contains('\n') || self.body.contains('\r') {
                    return Err(MemoryError::InvalidEntry(
                        "flat entry body must be a single line".to_owned(),
                    ));
                }
            }
            MemoryCategory::Knowledge => {
                if self.body.starts_with('\n') || self.body.ends_with('\n') {
                    return Err(MemoryError::InvalidEntry(
                        "knowledge body must not start or end with a newline".to_owned(),
                    ));
                }
            }
        }
        let total_chars = self.title.chars().count() + self.body.chars().count();
        if total_chars > config.max_entry_chars {
            return Err(MemoryError::TooLarge(format!(
                "entry exceeds max_entry_chars ({total_chars} > {})",
                config.max_entry_chars
            )));
        }
        Ok(())
    }

    /// Short one-line snippet for index/list/search results.
    pub fn snippet(&self, max_chars: usize) -> String {
        let mut snippet: String = self
            .body
            .chars()
            .take(max_chars)
            .map(|ch| {
                if ch == '\n' || ch == '\r' || ch == '\t' {
                    ' '
                } else {
                    ch
                }
            })
            .collect();
        if self.body.chars().count() > max_chars {
            snippet.push('…');
        }
        snippet
    }

    /// Canonical metadata JSON string stored inside the entry comment.
    pub(crate) fn meta_json(&self) -> String {
        let value = json!({
            "schema_version": ENTRY_SCHEMA_VERSION,
            "id": self.id.to_canonical_string(),
            "date": &self.date,
            "status": self.status.as_str(),
            "scope": self.scope.to_canonical_string(),
            "origin": self.origin.as_str(),
            "src": &self.src,
            "confirmed": &self.confirmed,
            "replaces": self.replaces.map(EntryId::to_canonical_string),
            "supersedes": self.supersedes.map(EntryId::to_canonical_string),
            "by": self.by.map(EntryId::to_canonical_string),
            "tags": &self.tags,
            "expires": &self.expires,
            "pinned": self.pinned,
            "user": self.user,
            "title": &self.title,
        });
        serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned())
    }
}

fn validate_scope_name_for(scope: &MemoryScope) -> MemoryResult<()> {
    match scope {
        MemoryScope::Global => Ok(()),
        MemoryScope::Project(name) | MemoryScope::Topic(name) => validate_scope_name(name),
    }
}

fn validate_ref_list(name: &str, values: &[String]) -> MemoryResult<()> {
    if values.len() > MAX_ENTRY_LIST_ITEMS {
        return Err(MemoryError::InvalidEntry(format!(
            "too many {name} references"
        )));
    }
    for value in values {
        validate_evidence_ref(name, value)?;
    }
    Ok(())
}

/// Validate an evidence/source reference format (`kind:value`).
pub fn validate_evidence_ref(field: &str, value: &str) -> MemoryResult<()> {
    if value.is_empty() || value.chars().count() > MAX_REF_CHARS {
        return Err(MemoryError::InvalidEntry(format!(
            "{field} reference length out of range"
        )));
    }
    if value.chars().any(|ch| ch.is_control()) {
        return Err(MemoryError::InvalidEntry(format!(
            "{field} reference contains control characters"
        )));
    }
    let Some((kind, target)) = value.split_once(':') else {
        return Err(MemoryError::InvalidEntry(format!(
            "{field} reference must be <kind>:<value>"
        )));
    };
    if kind.is_empty()
        || target.is_empty()
        || !kind
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(MemoryError::InvalidEntry(format!(
            "{field} reference has an invalid kind"
        )));
    }
    Ok(())
}

/// Input payload for creating a new entry; the store allocates the ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntry {
    /// Target memory category.
    pub category: MemoryCategory,
    /// Entry date `YYYY-MM-DD`.
    pub date: String,
    /// Scope.
    pub scope: MemoryScope,
    /// Origin/provenance actor.
    pub origin: MemoryOrigin,
    /// Source references.
    pub src: Vec<String>,
    /// Confirmation evidence references.
    pub confirmed: Vec<String>,
    /// Replaced entry relation.
    pub replaces: Option<EntryId>,
    /// Superseded entry relation.
    pub supersedes: Option<EntryId>,
    /// Superseding entry relation.
    pub by: Option<EntryId>,
    /// Optional tags.
    pub tags: Vec<String>,
    /// Optional expiry date.
    pub expires: Option<String>,
    /// User-pinned marker.
    pub pinned: bool,
    /// User-manual marker.
    pub user: bool,
    /// Optional title.
    pub title: String,
    /// Entry body.
    pub body: String,
    /// Optional explicit target entry file (defaults to the flat store file).
    pub path: Option<MemoryPath>,
}

impl NewEntry {
    /// Create a draft with global scope, extract origin, and flat target file.
    pub fn new(category: MemoryCategory, date: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            category,
            date: date.into(),
            scope: MemoryScope::Global,
            origin: MemoryOrigin::Extract,
            src: Vec::new(),
            confirmed: Vec::new(),
            replaces: None,
            supersedes: None,
            by: None,
            tags: Vec::new(),
            expires: None,
            pinned: false,
            user: false,
            title: String::new(),
            body: body.into(),
            path: None,
        }
    }

    /// Set the scope.
    pub fn with_scope(mut self, scope: MemoryScope) -> Self {
        self.scope = scope;
        self
    }

    /// Set the origin.
    pub fn with_origin(mut self, origin: MemoryOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// Set source references.
    pub fn with_src(mut self, src: Vec<String>) -> Self {
        self.src = src;
        self
    }

    /// Set confirmation references.
    pub fn with_confirmed(mut self, confirmed: Vec<String>) -> Self {
        self.confirmed = confirmed;
        self
    }

    /// Set the title.
    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = title.into();
        self
    }

    /// Set tags.
    pub fn with_tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    /// Mark the entry pinned.
    pub fn pinned(mut self) -> Self {
        self.pinned = true;
        self
    }

    /// Mark the entry as user-authored.
    pub fn user(mut self) -> Self {
        self.user = true;
        self
    }

    /// Set an explicit target entry path (flat or shard).
    pub fn with_path(mut self, path: MemoryPath) -> Self {
        self.path = Some(path);
        self
    }
}

/// One parsed entry with its logical file and positive line range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedEntry {
    /// Parsed memory entry.
    pub entry: MemoryEntry,
    /// 1-based first line.
    pub line_start: usize,
    /// 1-based last line.
    pub line_end: usize,
}

/// Classification of an entry-file parse diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryParseDiagnosticKind {
    /// A line/block that looks like an entry but is malformed or invalid.
    MalformedEntry,
    /// Unexpected non-empty non-entry text (prose/headings/index text) outside
    /// an entry; tolerated on read, diagnosed so rewrites can back it up.
    UnexpectedText,
}

/// Diagnostic for one malformed line/block or unexpected non-entry text inside
/// an entry file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryParseDiagnostic {
    /// Diagnostic classification.
    pub kind: EntryParseDiagnosticKind,
    /// 1-based line number.
    pub line: usize,
    /// Sanitized diagnostic message.
    pub message: String,
}

impl EntryParseDiagnostic {
    /// Whether this diagnostic blocks staged rewrites (malformed entry vs
    /// tolerated prose/index text).
    pub fn is_malformed_entry(&self) -> bool {
        self.kind == EntryParseDiagnosticKind::MalformedEntry
    }
}

/// Result of parsing one entry file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedEntryFile {
    /// Successfully parsed entries.
    pub entries: Vec<ParsedEntry>,
    /// Non-fatal diagnostics for malformed lines/blocks.
    pub diagnostics: Vec<EntryParseDiagnostic>,
}

/// Serialize entries into the canonical text format for one logical file.
pub fn serialize_entries_file(path: &MemoryPath, entries: &[MemoryEntry]) -> MemoryResult<String> {
    let category = path
        .category()
        .ok_or_else(|| MemoryError::InvalidPath("journal files are not entry files".to_owned()))?;
    let mut ordered: Vec<&MemoryEntry> = entries.iter().collect();
    ordered.sort_by_key(|entry| entry.id);
    for entry in &ordered {
        if entry.id.category() != category {
            return Err(MemoryError::InvalidEntry(
                "entry category does not match target file".to_owned(),
            ));
        }
    }
    let mut output = String::new();
    match category {
        MemoryCategory::Rules | MemoryCategory::Facts => {
            for entry in ordered {
                output.push_str("- [");
                output.push_str(&entry.id.to_canonical_string());
                output.push_str("] ");
                output.push_str(&entry.body);
                output.push(' ');
                output.push_str(META_OPEN);
                output.push_str(&entry.meta_json());
                output.push_str(META_CLOSE);
                output.push('\n');
            }
        }
        MemoryCategory::Knowledge => {
            for (index, entry) in ordered.iter().enumerate() {
                if index > 0 {
                    output.push('\n');
                }
                output.push_str("## [");
                output.push_str(&entry.id.to_canonical_string());
                output.push(']');
                if !entry.title.is_empty() {
                    output.push(' ');
                    output.push_str(&entry.title);
                }
                output.push('\n');
                output.push_str(META_OPEN);
                output.push_str(&entry.meta_json());
                output.push_str(META_CLOSE);
                output.push('\n');
                output.push_str(&entry.body);
                output.push('\n');
            }
        }
    }
    validate_text_str(&output)?;
    Ok(output)
}

/// Parse one entry file into entries plus non-fatal diagnostics.
pub fn parse_entries_file(path: &MemoryPath, text: &str, config: &MemoryConfig) -> ParsedEntryFile {
    let Some(category) = path.category() else {
        return ParsedEntryFile {
            entries: Vec::new(),
            diagnostics: vec![EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: 1,
                message: "journal file is not an entry file".to_owned(),
            }],
        };
    };
    let lines: Vec<&str> = text.split('\n').collect();
    let mut result = ParsedEntryFile::default();
    match category {
        MemoryCategory::Rules | MemoryCategory::Facts => {
            for (index, line) in lines.iter().enumerate() {
                let line_number = index + 1;
                if line.is_empty() {
                    continue;
                }
                if !line.starts_with("- [") {
                    result.diagnostics.push(EntryParseDiagnostic {
                        kind: EntryParseDiagnosticKind::UnexpectedText,
                        line: line_number,
                        message: "unexpected non-entry text line".to_owned(),
                    });
                    continue;
                }
                match parse_flat_line(line_number, line, config) {
                    Ok(entry) if entry.id.category() == category => {
                        result.entries.push(ParsedEntry {
                            entry,
                            line_start: line_number,
                            line_end: line_number,
                        });
                    }
                    Ok(_) => result.diagnostics.push(EntryParseDiagnostic {
                        kind: EntryParseDiagnosticKind::MalformedEntry,
                        line: line_number,
                        message: "entry category does not match file".to_owned(),
                    }),
                    Err(message) => result.diagnostics.push(EntryParseDiagnostic {
                        kind: EntryParseDiagnosticKind::MalformedEntry,
                        line: line_number,
                        message,
                    }),
                }
            }
        }
        MemoryCategory::Knowledge => parse_knowledge_blocks(text, config, &mut result),
    }
    result
}

fn parse_flat_line(
    line_number: usize,
    line: &str,
    config: &MemoryConfig,
) -> Result<MemoryEntry, String> {
    let rest = line
        .strip_prefix("- [")
        .ok_or_else(|| "malformed flat entry prefix".to_owned())?;
    let Some((id_part, remainder)) = rest.split_once("] ") else {
        return Err("malformed flat entry id separator".to_owned());
    };
    let id = EntryId::parse(id_part).map_err(|error| format!("invalid entry id: {error}"))?;
    let marker_index = remainder
        .rfind(META_OPEN)
        .ok_or_else(|| "flat entry missing metadata comment".to_owned())?;
    let after_marker = &remainder[marker_index + META_OPEN.len()..];
    let meta_json = after_marker
        .strip_suffix(META_CLOSE)
        .ok_or_else(|| "flat entry metadata comment is not closed".to_owned())?;
    let before_marker = &remainder[..marker_index];
    let body = before_marker
        .strip_suffix(' ')
        .ok_or_else(|| "flat entry body separator is missing".to_owned())?
        .to_owned();
    let mut entry =
        parse_meta_json(meta_json).map_err(|error| format!("invalid metadata: {error}"))?;
    if entry.id != id {
        return Err("flat entry header id does not match metadata id".to_owned());
    }
    entry.body = body;
    entry.normalize();
    entry
        .validate(config)
        .map_err(|error| format!("entry validation failed at line {line_number}: {error}"))?;
    Ok(entry)
}

fn parse_knowledge_blocks(text: &str, config: &MemoryConfig, result: &mut ParsedEntryFile) {
    let lines: Vec<&str> = text.split('\n').collect();
    let mut index = 0_usize;
    while index < lines.len() {
        let line = lines[index];
        if !line.starts_with("## [") {
            if !line.is_empty() {
                result.diagnostics.push(EntryParseDiagnostic {
                    kind: EntryParseDiagnosticKind::UnexpectedText,
                    line: index + 1,
                    message: "unexpected non-entry knowledge prose line".to_owned(),
                });
            }
            index += 1;
            continue;
        }
        let header_line = index + 1;
        let Some(rest) = line.strip_prefix("## [") else {
            index += 1;
            continue;
        };
        let Some((id_part, after_id)) = rest.split_once(']') else {
            result.diagnostics.push(EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: header_line,
                message: "malformed knowledge block header".to_owned(),
            });
            index += 1;
            continue;
        };
        let id = match EntryId::parse(id_part) {
            Ok(id) if id.category() == MemoryCategory::Knowledge => id,
            _ => {
                result.diagnostics.push(EntryParseDiagnostic {
                    kind: EntryParseDiagnosticKind::MalformedEntry,
                    line: header_line,
                    message: "invalid knowledge entry id".to_owned(),
                });
                index += 1;
                continue;
            }
        };
        let title = after_id.strip_prefix(' ').unwrap_or(after_id).to_owned();
        let meta_line_index = index + 1;
        let Some(meta_line) = lines.get(meta_line_index) else {
            result.diagnostics.push(EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: header_line,
                message: "knowledge block missing metadata line".to_owned(),
            });
            break;
        };
        let trimmed_meta = meta_line.trim();
        let Some(meta_json) = trimmed_meta
            .strip_prefix(META_OPEN)
            .and_then(|value| value.strip_suffix(META_CLOSE))
        else {
            result.diagnostics.push(EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: header_line,
                message: "knowledge block missing metadata comment".to_owned(),
            });
            index += 1;
            continue;
        };
        let mut entry = match parse_meta_json(meta_json) {
            Ok(entry) => entry,
            Err(message) => {
                result.diagnostics.push(EntryParseDiagnostic {
                    kind: EntryParseDiagnosticKind::MalformedEntry,
                    line: header_line,
                    message: format!("invalid metadata: {message}"),
                });
                index = meta_line_index + 1;
                continue;
            }
        };
        if entry.id != id {
            result.diagnostics.push(EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: header_line,
                message: "knowledge header id does not match metadata id".to_owned(),
            });
            index = meta_line_index + 1;
            continue;
        }
        if entry.title != title {
            result.diagnostics.push(EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: header_line,
                message: "knowledge header title does not match metadata title".to_owned(),
            });
            index = meta_line_index + 1;
            continue;
        }
        let body_start = meta_line_index + 1;
        let mut cursor = body_start;
        while cursor < lines.len() && !lines[cursor].starts_with("## [") {
            cursor += 1;
        }
        let mut block_lines: Vec<&str> = lines[body_start..cursor].to_vec();
        while block_lines.last().is_some_and(|line| line.is_empty()) {
            block_lines.pop();
        }
        let body = block_lines.join("\n");
        entry.body = body;
        entry.normalize();
        if let Err(error) = entry.validate(config) {
            result.diagnostics.push(EntryParseDiagnostic {
                kind: EntryParseDiagnosticKind::MalformedEntry,
                line: header_line,
                message: format!("entry validation failed: {error}"),
            });
            index = cursor;
            continue;
        }
        let line_end = body_start + block_lines.len();
        result.entries.push(ParsedEntry {
            entry,
            line_start: header_line,
            line_end,
        });
        index = cursor;
    }
}

fn parse_meta_json(meta_json: &str) -> Result<MemoryEntry, String> {
    let value: Value =
        serde_json::from_str(meta_json).map_err(|_| "metadata is not valid JSON".to_owned())?;
    let object = value
        .as_object()
        .ok_or_else(|| "metadata must be a JSON object".to_owned())?;
    if let Some(version) = object.get("schema_version") {
        let version = version
            .as_u64()
            .ok_or_else(|| "schema_version must be an integer".to_owned())?;
        if version != u64::from(ENTRY_SCHEMA_VERSION) {
            return Err(format!("unsupported entry schema_version {version}"));
        }
    }
    let id_text = required_str(object, "id")?;
    let id = EntryId::parse(id_text).map_err(|error| error.to_string())?;
    let date = required_str(object, "date")?.to_owned();
    let status =
        MemoryStatus::parse(required_str(object, "status")?).map_err(|error| error.to_string())?;
    let scope =
        MemoryScope::parse(required_str(object, "scope")?).map_err(|error| error.to_string())?;
    let origin =
        MemoryOrigin::parse(required_str(object, "origin")?).map_err(|error| error.to_string())?;
    let src = string_array(object, "src", true)?;
    let confirmed = string_array(object, "confirmed", true)?;
    let replaces = optional_id(object, "replaces")?;
    let supersedes = optional_id(object, "supersedes")?;
    let by = optional_id(object, "by")?;
    let tags = string_array(object, "tags", false)?;
    let expires = optional_str(object, "expires")?;
    let pinned = optional_bool(object, "pinned", false)?;
    let user = optional_bool(object, "user", false)?;
    let title = optional_str(object, "title")?.unwrap_or_default();
    // Body is stored on the text line/block, not in metadata; it is filled by
    // the caller before validation.
    Ok(MemoryEntry {
        id,
        date,
        status,
        scope,
        origin,
        src,
        confirmed,
        replaces,
        supersedes,
        by,
        tags,
        expires,
        pinned,
        user,
        title,
        body: String::new(),
    })
}

fn required_str<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a str, String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing string field {key}"))
}

fn optional_str(object: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(format!("field {key} must be a string or null")),
    }
}

fn optional_bool(object: &Map<String, Value>, key: &str, default: bool) -> Result<bool, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(format!("field {key} must be a boolean")),
    }
}

fn string_array(
    object: &Map<String, Value>,
    key: &str,
    required: bool,
) -> Result<Vec<String>, String> {
    match object.get(key) {
        None | Some(Value::Null) if !required => Ok(Vec::new()),
        Some(Value::Array(values)) => {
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
        Some(_) => Err(format!("field {key} must be an array of strings")),
        None => Err(format!("missing array field {key}")),
    }
}

fn optional_id(object: &Map<String, Value>, key: &str) -> Result<Option<EntryId>, String> {
    match optional_str(object, key)? {
        None => Ok(None),
        Some(value) => EntryId::parse(&value)
            .map(Some)
            .map_err(|error| format!("field {key} is invalid: {error}")),
    }
}

/// Parse a logical entry locator (`R-0001` or `rules.md#R-0001`).
pub fn parse_entry_locator(locator: &str) -> MemoryResult<(Option<MemoryPath>, EntryId)> {
    let (path, id_part) = split_logical_entry_ref(locator)?;
    let id = EntryId::parse(id_part)?;
    if let Some(path) = &path
        && path.category() != Some(id.category())
    {
        return Err(MemoryError::InvalidPath(
            "entry reference category does not match id".to_owned(),
        ));
    }
    Ok((path, id))
}
