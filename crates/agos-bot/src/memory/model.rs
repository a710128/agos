//! Memory entries, pages, parsing, rendering, and logical page paths.
//!
//! Spec: docs/architecture/memory-store.md

use crate::memory::fs as memio;
use agos_domain::{MessageId, TurnId};
use std::fmt;

/// Memory entry kind: rules (`R`), facts (`F`), knowledge (`K`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EntryKind {
    /// Rules (`R`, `rules`).
    Rules,
    /// Facts (`F`, `facts`).
    Facts,
    /// Knowledge (`K`, `knowledge`).
    Knowledge,
}

impl EntryKind {
    /// Single-letter ID prefix.
    pub const fn letter(self) -> char {
        match self {
            Self::Rules => 'R',
            Self::Facts => 'F',
            Self::Knowledge => 'K',
        }
    }

    /// Directory/root-page stem name.
    pub const fn dir_name(self) -> &'static str {
        match self {
            Self::Rules => "rules",
            Self::Facts => "facts",
            Self::Knowledge => "knowledge",
        }
    }

    /// Parse from `R`/`F`/`K` letter.
    pub fn from_letter(letter: char) -> Option<Self> {
        match letter {
            'R' => Some(Self::Rules),
            'F' => Some(Self::Facts),
            'K' => Some(Self::Knowledge),
            _ => None,
        }
    }

    /// Parse from `rules`/`facts`/`knowledge` name (or letter).
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "rules" | "R" => Some(Self::Rules),
            "facts" | "F" => Some(Self::Facts),
            "knowledge" | "K" => Some(Self::Knowledge),
            _ => None,
        }
    }

    /// All kinds in deterministic order.
    pub const fn all() -> [Self; 3] {
        [Self::Rules, Self::Facts, Self::Knowledge]
    }
}

impl fmt::Display for EntryKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.dir_name())
    }
}

/// Entry identifier `(kind, number)`, rendered as `R-0001` (minimum 4 digits).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryId {
    /// Entry kind.
    pub kind: EntryKind,
    /// Positive monotonic number.
    pub number: u64,
}

impl EntryId {
    /// Construct a validated entry identifier.
    pub fn new(kind: EntryKind, number: u64) -> Option<Self> {
        if number == 0 {
            None
        } else {
            Some(Self { kind, number })
        }
    }

    /// Parse an entry identifier header token (for example `R-0001`).
    pub fn parse(value: &str) -> Option<Self> {
        let bytes = value.as_bytes();
        if bytes.len() < 6 || bytes[1] != b'-' {
            return None;
        }
        let kind = EntryKind::from_letter(bytes[0] as char)?;
        let digits = &value[2..];
        if digits.len() < 4 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let number: u64 = digits.parse().ok()?;
        Self::new(kind, number)
    }
}

impl fmt::Display for EntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{:04}", self.kind.letter(), self.number)
    }
}

/// Entry lifecycle status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryStatus {
    /// Active and injected/searchable by default.
    Active,
    /// Superseded by a newer immutable version.
    Superseded,
    /// Archived ("forgotten"), hidden from default injection/search.
    Archived,
}

impl EntryStatus {
    /// Parse a status field value.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "superseded" => Some(Self::Superseded),
            "archived" => Some(Self::Archived),
            _ => None,
        }
    }

    /// Canonical field value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Superseded => "superseded",
            Self::Archived => "archived",
        }
    }
}

impl fmt::Display for EntryStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Entry origin: collector, tidy, or user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryOrigin {
    /// Written by the collector.
    Collect,
    /// Written by tidy.
    Tidy,
    /// Written or hand-authored by the user.
    User,
}

impl EntryOrigin {
    /// Parse an origin field value.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "collect" => Some(Self::Collect),
            "tidy" => Some(Self::Tidy),
            "user" => Some(Self::User),
            _ => None,
        }
    }

    /// Canonical field value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Collect => "collect",
            Self::Tidy => "tidy",
            Self::User => "user",
        }
    }
}

impl fmt::Display for EntryOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validate a `YYYY-MM-DD` calendar date string.
pub fn is_valid_date(date: &str) -> bool {
    let bytes = date.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    if !bytes
        .iter()
        .enumerate()
        .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit())
    {
        return false;
    }
    let year: u32 = match date[0..4].parse() {
        Ok(year) if year > 0 => year,
        _ => return false,
    };
    let month: u32 = match date[5..7].parse() {
        Ok(month) if (1..=12).contains(&month) => month,
        _ => return false,
    };
    let day: u32 = match date[8..10].parse() {
        Ok(day) if day >= 1 => day,
        _ => return false,
    };
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    day <= max_day
}

/// Validate one evidence reference token (`msg_...` or `turn_...`).
pub fn is_valid_evidence_ref(value: &str) -> bool {
    MessageId::parse(value).is_ok() || TurnId::parse(value).is_ok()
}

/// One memory entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Stable entry identifier.
    pub id: EntryId,
    /// Lifecycle status.
    pub status: EntryStatus,
    /// Date assigned to the entry (`YYYY-MM-DD`).
    pub date: String,
    /// Origin of the entry.
    pub origin: EntryOrigin,
    /// Evidence references (`msg_`/`turn_` IDs), one or more.
    pub evidence: Vec<String>,
    /// Whether the entry is protected from automatic mutation.
    pub pinned: bool,
    /// New entry that supersedes this entry, when present.
    pub superseded_by: Option<EntryId>,
    /// Body text; the first line is the index summary.
    pub body: String,
    raw: Option<String>,
}

impl Entry {
    /// Construct a canonical entry without preserved raw text.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: EntryId,
        status: EntryStatus,
        date: String,
        origin: EntryOrigin,
        evidence: Vec<String>,
        pinned: bool,
        superseded_by: Option<EntryId>,
        body: String,
    ) -> Self {
        Self {
            id,
            status,
            date,
            origin,
            evidence,
            pinned,
            superseded_by,
            body,
            raw: None,
        }
    }

    /// Index summary: the first body line.
    pub fn summary(&self) -> &str {
        self.body.lines().next().unwrap_or("").trim()
    }

    /// Whether automatic operations must not add, modify, merge, or archive this entry.
    pub fn is_protected(&self) -> bool {
        self.origin == EntryOrigin::User || self.pinned
    }

    /// Render this entry canonically (no trailing newline).
    pub fn render_canonical(&self) -> String {
        let mut out = String::new();
        out.push_str("## ");
        out.push_str(&self.id.to_string());
        out.push('\n');
        out.push_str("status: ");
        out.push_str(self.status.as_str());
        out.push('\n');
        out.push_str("date: ");
        out.push_str(&self.date);
        out.push('\n');
        out.push_str("origin: ");
        out.push_str(self.origin.as_str());
        out.push('\n');
        for item in &self.evidence {
            out.push_str("evidence: ");
            out.push_str(item);
            out.push('\n');
        }
        out.push_str("pinned: ");
        out.push_str(if self.pinned { "true" } else { "false" });
        out.push('\n');
        if let Some(superseded_by) = &self.superseded_by {
            out.push_str("superseded_by: ");
            out.push_str(&superseded_by.to_string());
            out.push('\n');
        }
        out.push('\n');
        out.push_str(self.body.trim_end_matches('\n'));
        out
    }

    fn render_block(&self) -> String {
        self.raw.clone().unwrap_or_else(|| self.render_canonical())
    }

    fn mark_modified(&mut self) {
        self.raw = None;
    }
}

/// Validate the body of a new or modified entry.
pub fn validate_entry_body(body: &str) -> Result<(), String> {
    if let Err(error) = memio::validate_text(body) {
        return Err(error.to_string());
    }
    if body.trim().is_empty() {
        return Err("entry body must not be empty".to_owned());
    }
    let first = body.lines().next().unwrap_or("");
    if first.trim().is_empty() {
        return Err("entry body first line must be the summary".to_owned());
    }
    for line in body.lines() {
        if parse_header_shape(line).is_some() {
            return Err("entry body must not contain an entry header line".to_owned());
        }
    }
    Ok(())
}

/// Validate an entry's metadata fields.
pub fn validate_entry_fields(entry: &Entry) -> Result<(), String> {
    if !is_valid_date(&entry.date) {
        return Err(format!("invalid entry date {:?}", entry.date));
    }
    if entry.evidence.is_empty() {
        return Err("entry must contain at least one evidence line".to_owned());
    }
    for item in &entry.evidence {
        if !is_valid_evidence_ref(item) {
            return Err(format!("invalid evidence reference {item:?}"));
        }
    }
    if entry.status == EntryStatus::Superseded && entry.superseded_by.is_none() {
        return Err("superseded entry requires superseded_by".to_owned());
    }
    if let Some(target) = &entry.superseded_by {
        if target.kind != entry.id.kind {
            return Err("superseded_by kind must match entry kind".to_owned());
        }
        if *target == entry.id {
            return Err("entry must not supersede itself".to_owned());
        }
    }
    validate_entry_body(&entry.body)
}

/// Logical page path below the memory root.
///
/// Allowed forms:
/// - root pages: `rules.md`, `facts.md`, `knowledge.md`
/// - shard pages: `<kind>/<seg>[/<seg>].md` with `seg = [a-z0-9][a-z0-9_-]{0,31}`
/// - archive pages: `archive/<kind>/<seg>[/<seg>].md`
///
/// Journal, state, transaction, and path-escape forms are rejected.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PagePath(String);

impl PagePath {
    /// Parse and validate a logical page path.
    pub fn parse(value: &str) -> Result<Self, PageParseError> {
        if value.is_empty()
            || value.starts_with('/')
            || value.contains('\\')
            || value.contains('\0')
        {
            return Err(PageParseError::InvalidPagePath(value.to_owned()));
        }
        let parts: Vec<&str> = value.split('/').collect();
        if parts
            .iter()
            .any(|part| part.is_empty() || *part == "." || *part == "..")
        {
            return Err(PageParseError::InvalidPagePath(value.to_owned()));
        }
        let last = parts[parts.len() - 1];
        let stem = last
            .strip_suffix(".md")
            .ok_or_else(|| PageParseError::InvalidPagePath(value.to_owned()))?;
        if stem.is_empty() {
            return Err(PageParseError::InvalidPagePath(value.to_owned()));
        }
        if parts.len() == 1 {
            if parts[0] == "rules.md" || parts[0] == "facts.md" || parts[0] == "knowledge.md" {
                return Ok(Self(value.to_owned()));
            }
            return Err(PageParseError::InvalidPagePath(value.to_owned()));
        }
        let archive = parts[0] == "archive";
        let kind_index = usize::from(archive);
        if parts.len() < kind_index + 2 {
            return Err(PageParseError::InvalidPagePath(value.to_owned()));
        }
        let kind_name = parts[kind_index];
        if !matches!(kind_name, "rules" | "facts" | "knowledge") {
            return Err(PageParseError::InvalidPagePath(value.to_owned()));
        }
        let segments = &parts[kind_index + 1..];
        let last_segments = segments.len();
        for (index, segment) in segments.iter().enumerate() {
            let candidate = if index + 1 == last_segments {
                stem
            } else {
                segment
            };
            if !is_valid_segment(candidate) {
                return Err(PageParseError::InvalidPagePath(value.to_owned()));
            }
        }
        Ok(Self(value.to_owned()))
    }

    /// Borrow the canonical logical page path.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Page kind derived from the path.
    pub fn kind(&self) -> EntryKind {
        if let Some(rest) = self.0.strip_prefix("archive/") {
            let name = rest.split('/').next().unwrap_or("");
            EntryKind::from_name(name).expect("validated archive kind")
        } else if !self.0.contains('/') {
            EntryKind::from_name(self.0.strip_suffix(".md").unwrap_or(""))
                .expect("validated root kind")
        } else {
            let name = self.0.split('/').next().unwrap_or("");
            EntryKind::from_name(name).expect("validated shard kind")
        }
    }

    /// Whether this is a root page.
    pub fn is_root(&self) -> bool {
        !self.0.contains('/')
    }

    /// Whether this is an archive page.
    pub fn is_archive(&self) -> bool {
        self.0.starts_with("archive/")
    }

    /// Whether this is a non-archive shard page.
    pub fn is_shard(&self) -> bool {
        !self.is_root() && !self.is_archive()
    }

    /// Page stem without the `.md` suffix.
    pub fn stem(&self) -> &str {
        self.0.strip_suffix(".md").unwrap_or(&self.0)
    }
}

impl fmt::Display for PagePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validation error for a logical page path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageParseError {
    /// The path is not an allowed memory page path.
    InvalidPagePath(String),
}

impl fmt::Display for PageParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPagePath(path) => write!(f, "invalid memory page ref {path:?}"),
        }
    }
}

impl std::error::Error for PageParseError {}

fn is_valid_segment(segment: &str) -> bool {
    if segment.is_empty() || segment.len() > 32 {
        return false;
    }
    let mut bytes = segment.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes.all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
    })
}

/// Archive page path for an entry kind and date.
pub fn archive_page_for(kind: EntryKind, date: &str) -> Result<PagePath, PageParseError> {
    if !is_valid_date(date) {
        return Err(PageParseError::InvalidPagePath(format!(
            "invalid archive date {date:?}"
        )));
    }
    PagePath::parse(&format!("archive/{}/{}.md", kind.dir_name(), date))
}

/// Parse a candidate entry header line of the form `## [RFK]-0001`.
fn parse_header_shape(line: &str) -> Option<(char, &str)> {
    let rest = line.strip_prefix("## ")?;
    let bytes = rest.as_bytes();
    if bytes.len() < 6 || bytes[1] != b'-' {
        return None;
    }
    let kind = bytes[0] as char;
    if !matches!(kind, 'R' | 'F' | 'K') {
        return None;
    }
    let digits = &rest[2..];
    if digits.len() < 4 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((kind, digits))
}

fn parse_header_entry_id(line: &str) -> Option<EntryId> {
    let (kind, digits) = parse_header_shape(line)?;
    let kind = EntryKind::from_letter(kind)?;
    let number: u64 = digits.parse().ok()?;
    EntryId::new(kind, number)
}

/// Default header text for an empty page.
pub fn default_page_header(path: &PagePath) -> String {
    if path.is_root() {
        format!("# {}", path.kind().dir_name())
            .chars()
            .enumerate()
            .map(|(index, ch)| {
                if index == 2 {
                    ch.to_ascii_uppercase()
                } else {
                    ch
                }
            })
            .collect()
    } else {
        format!("# {}", path.as_str())
    }
}

/// Parsed memory page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// Logical page path.
    pub path: PagePath,
    /// Free-form header text before the first entry.
    pub header: String,
    /// Parsed entries in file order.
    pub entries: Vec<Entry>,
    /// Whether the page is degraded (read-only diagnostic).
    pub degraded: bool,
    /// Degraded diagnostics, if any.
    pub diagnostics: Vec<String>,
    raw_original: Option<String>,
}

impl Page {
    /// Construct an empty page with the default header for its path.
    pub fn empty(path: PagePath) -> Self {
        let header = default_page_header(&path);
        Self {
            path,
            header,
            entries: Vec::new(),
            degraded: false,
            diagnostics: Vec::new(),
            raw_original: None,
        }
    }

    /// Construct an empty page with an explicit header.
    pub fn with_header(path: PagePath, header: String) -> Self {
        Self {
            path,
            header,
            entries: Vec::new(),
            degraded: false,
            diagnostics: Vec::new(),
            raw_original: None,
        }
    }

    /// Render the page canonically; degraded pages preserve their original bytes.
    pub fn render(&self) -> String {
        if self.degraded
            && let Some(raw) = &self.raw_original
        {
            return raw.clone();
        }
        let mut out = String::new();
        if !self.header.is_empty() {
            out.push_str(self.header.trim_end_matches('\n'));
            out.push('\n');
            if !self.entries.is_empty() {
                out.push('\n');
            }
        }
        for (index, entry) in self.entries.iter().enumerate() {
            if index > 0 {
                out.push('\n');
            }
            out.push_str(&entry.render_block());
            out.push('\n');
        }
        out
    }

    /// Raw original bytes captured at parse time, when available.
    pub fn raw_snapshot(&self) -> Option<&str> {
        self.raw_original.as_deref()
    }

    /// Whether the page contains any protected entry (user origin or pinned).
    pub fn is_frozen(&self) -> bool {
        self.entries.iter().any(Entry::is_protected)
    }

    /// Whether the page raw headers mention `id` (used for degraded skip detection).
    pub fn raw_contains_id(&self, id: EntryId) -> bool {
        if let Some(raw) = &self.raw_original {
            raw.lines()
                .any(|line| parse_header_entry_id(line) == Some(id))
        } else {
            self.entries.iter().any(|entry| entry.id == id)
        }
    }

    /// Whether the page raw bytes contain any entry header matching `id`.
    pub fn contains_entry(&self, id: EntryId) -> bool {
        self.entries.iter().any(|entry| entry.id == id) || self.raw_contains_id(id)
    }

    /// Mark the page degraded and attach a diagnostic.
    pub fn mark_degraded(&mut self, diagnostic: impl Into<String>) {
        self.degraded = true;
        self.diagnostics.push(diagnostic.into());
    }

    /// Parse page content into a page, marking it degraded on any violation.
    pub fn parse(path: PagePath, content: &str) -> Self {
        let mut diagnostics = Vec::new();
        let mut degraded = false;
        let mut lines: Vec<&str> = content.split('\n').collect();
        if lines.last() == Some(&"") {
            lines.pop();
        }
        let mut header_lines: Vec<&str> = Vec::new();
        let mut blocks: Vec<Vec<&str>> = Vec::new();
        let mut current: Option<Vec<&str>> = None;
        for line in lines {
            if parse_header_shape(line).is_some() {
                if let Some(block) = current.take() {
                    blocks.push(block);
                }
                current = Some(vec![line]);
            } else if let Some(block) = current.as_mut() {
                block.push(line);
            } else {
                header_lines.push(line);
            }
        }
        if let Some(block) = current.take() {
            blocks.push(block);
        }
        while header_lines.last() == Some(&"") {
            header_lines.pop();
        }
        let header = header_lines.join("\n");
        let expected_kind = path.kind();
        let mut entries: Vec<Entry> = Vec::new();
        let mut seen_ids: std::collections::BTreeSet<EntryId> = std::collections::BTreeSet::new();
        for block in blocks {
            let mut end = block.len();
            while end > 0 && block[end - 1].is_empty() {
                end -= 1;
            }
            let block = &block[..end];
            let Some(first) = block.first() else {
                continue;
            };
            let Some(id) = parse_header_entry_id(first) else {
                degraded = true;
                diagnostics.push(format!("invalid entry header {:?}", first));
                continue;
            };
            if id.kind != expected_kind {
                degraded = true;
                diagnostics.push(format!(
                    "entry {id} kind differs from page kind {}",
                    expected_kind.dir_name()
                ));
            }
            match parse_entry_block(id, block) {
                Ok(mut entry) => {
                    if !seen_ids.insert(id) {
                        degraded = true;
                        diagnostics.push(format!("duplicate entry id {id}"));
                    } else {
                        entry.raw = Some(block.join("\n"));
                        entries.push(entry);
                    }
                }
                Err(reason) => {
                    degraded = true;
                    diagnostics.push(format!("entry {id}: {reason}"));
                }
            }
        }
        if content.contains('\0') {
            degraded = true;
            diagnostics.push("page contains NUL byte".to_owned());
        }
        Self {
            path,
            header,
            entries,
            degraded,
            diagnostics,
            raw_original: Some(content.to_owned()),
        }
    }
}

fn parse_entry_block(id: EntryId, block: &[&str]) -> Result<Entry, String> {
    let mut status: Option<EntryStatus> = None;
    let mut date: Option<String> = None;
    let mut origin: Option<EntryOrigin> = None;
    let mut evidence: Vec<String> = Vec::new();
    let mut pinned: Option<bool> = None;
    let mut superseded_by: Option<EntryId> = None;
    let mut index = 1;
    let mut separator_index: Option<usize> = None;
    while index < block.len() {
        let line = block[index];
        if line.is_empty() {
            separator_index = Some(index);
            break;
        }
        let Some((key, value)) = line.split_once(':') else {
            return Err(format!("malformed metadata line {line:?}"));
        };
        let key = key.trim();
        let value = value.trim();
        match key {
            "status" => {
                if status.is_some() {
                    return Err("duplicate status field".to_owned());
                }
                status = Some(
                    EntryStatus::parse(value).ok_or_else(|| format!("invalid status {value:?}"))?,
                );
            }
            "date" => {
                if date.is_some() {
                    return Err("duplicate date field".to_owned());
                }
                if !is_valid_date(value) {
                    return Err(format!("invalid date {value:?}"));
                }
                date = Some(value.to_owned());
            }
            "origin" => {
                if origin.is_some() {
                    return Err("duplicate origin field".to_owned());
                }
                origin = Some(
                    EntryOrigin::parse(value).ok_or_else(|| format!("invalid origin {value:?}"))?,
                );
            }
            "evidence" => {
                if value.is_empty() || !is_valid_evidence_ref(value) {
                    return Err(format!("invalid evidence reference {value:?}"));
                }
                evidence.push(value.to_owned());
            }
            "pinned" => {
                if pinned.is_some() {
                    return Err("duplicate pinned field".to_owned());
                }
                pinned = Some(match value {
                    "true" => true,
                    "false" => false,
                    _ => return Err(format!("invalid pinned value {value:?}")),
                });
            }
            "superseded_by" => {
                if superseded_by.is_some() {
                    return Err("duplicate superseded_by field".to_owned());
                }
                superseded_by = Some(
                    EntryId::parse(value)
                        .ok_or_else(|| format!("invalid superseded_by value {value:?}"))?,
                );
            }
            _ => return Err(format!("unknown metadata field {key:?}")),
        }
        index += 1;
    }
    let Some(separator_index) = separator_index else {
        return Err("missing metadata/body separator".to_owned());
    };
    let status = status.ok_or_else(|| "missing status field".to_owned())?;
    let date = date.ok_or_else(|| "missing date field".to_owned())?;
    let origin = origin.ok_or_else(|| "missing origin field".to_owned())?;
    let pinned = pinned.ok_or_else(|| "missing pinned field".to_owned())?;
    if evidence.is_empty() {
        return Err("missing evidence field".to_owned());
    }
    let mut body_end = block.len();
    while body_end > separator_index + 1 && block[body_end - 1].is_empty() {
        body_end -= 1;
    }
    let body = block[separator_index + 1..body_end].join("\n");
    let entry = Entry::new(
        id,
        status,
        date,
        origin,
        evidence,
        pinned,
        superseded_by,
        body,
    );
    validate_entry_fields(&entry)?;
    Ok(entry)
}

/// Scan raw page bytes for maximum entry IDs per kind (used by `next_ids` recovery).
pub fn scan_entry_ids(raw: &str) -> [u64; 3] {
    let mut max = [0_u64; 3];
    for line in raw.lines() {
        let Some((kind, digits)) = parse_header_shape(line) else {
            continue;
        };
        let index = match kind {
            'R' => 0,
            'F' => 1,
            'K' => 2,
            _ => continue,
        };
        if let Ok(number) = digits.parse::<u64>()
            && number > max[index]
        {
            max[index] = number;
        }
    }
    max
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{DeterministicIdGenerator, IdGenerator};

    #[test]
    fn entry_id_and_date_rules() {
        // INV-MEM-6: entry IDs parse strictly and stay monotonic-formatted.
        let id = EntryId::parse("R-0001").expect("valid id");
        assert_eq!(id.to_string(), "R-0001");
        assert!(EntryId::parse("R-001").is_none());
        assert!(EntryId::parse("X-0001").is_none());
        assert!(EntryId::parse("R-0000").is_none());
        assert!(is_valid_date("2027-01-01"));
        assert!(is_valid_date("2028-02-29"));
        assert!(!is_valid_date("2027-02-29"));
        assert!(!is_valid_date("2027-13-01"));
    }

    #[test]
    fn page_parse_render_and_degraded_detection() {
        // INV-MEM-8: malformed metadata, duplicate IDs, and kind mismatch degrade a page.
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let msg = ids.next_message_id().to_string();
        let content = format!(
            "# Rules\ncustom header\n\n## R-0001\nstatus: active\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nSummary line\nBody line\n"
        );
        let path = PagePath::parse("rules.md").expect("path");
        let page = Page::parse(path.clone(), &content);
        assert!(!page.degraded, "{:?}", page.diagnostics);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].summary(), "Summary line");
        assert!(page.render().contains("custom header"));
        assert!(page.render().contains("Summary line"));

        let duplicate = format!(
            "{content}\n## R-0001\nstatus: active\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nDup\n"
        );
        let degraded = Page::parse(path.clone(), &duplicate);
        assert!(degraded.degraded);
        assert!(degraded.diagnostics.iter().any(|d| d.contains("duplicate")));

        let wrong_kind = format!(
            "## F-0001\nstatus: active\ndate: 2027-01-01\norigin: collect\nevidence: {msg}\npinned: false\n\nWrong kind\n"
        );
        let degraded = Page::parse(path, &wrong_kind);
        assert!(degraded.degraded);
    }

    #[test]
    fn page_paths_validate_layout_and_reject_escape() {
        assert!(PagePath::parse("rules.md").is_ok());
        assert!(PagePath::parse("facts/a/b2.md").is_ok());
        assert!(PagePath::parse("archive/knowledge/2027-01-01.md").is_ok());
        assert!(PagePath::parse("../rules.md").is_err());
        assert!(PagePath::parse("journal/2027-01-01.jsonl").is_err());
        assert!(PagePath::parse("state.json").is_err());
        assert!(PagePath::parse("rules/UPPER.md").is_err());
        assert!(PagePath::parse("rules/a..b.md").is_err());
        assert_eq!(
            archive_page_for(EntryKind::Facts, "2027-01-01")
                .unwrap()
                .as_str(),
            "archive/facts/2027-01-01.md"
        );
    }

    #[test]
    fn raw_id_scan_finds_max_per_kind() {
        let raw = "## R-0007\ntext\n## F-0012\n## K-0003\n## R-0002\n";
        assert_eq!(scan_entry_ids(raw), [7, 12, 3]);
    }
}
