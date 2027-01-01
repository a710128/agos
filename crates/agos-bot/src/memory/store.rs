//! Per-Bot file-backed memory store: load/recover, single-writer serialization,
//! atomic writes, protection rules, derived index, journal, and read-only
//! query APIs.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use agos_domain::{Bot, BotId, BotStatus};

use crate::memory::atomic::{
    append_text_bytes, apply_staged_text_files, atomic_write_text, cleanup_stale_temp_files,
    quarantine_relative, read_optional_text, relative_path, resolve_existing_dir_secure,
    validate_text_bytes,
};
use crate::memory::config::MemoryConfig;
use crate::memory::entry::{
    EntryId, MemoryEntry, MemoryOrigin, MemoryScope, MemoryStatus, NewEntry, parse_entries_file,
    parse_entry_locator, serialize_entries_file,
};
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::index::{
    DerivedIndex, ENTRY_INDEX_FILE, EntryIndexRecord, INDEX_MANIFEST_FILE, JOURNAL_INDEX_FILE,
    JournalIndexRecord,
};
use crate::memory::journal::{
    DEFAULT_QUERY_LIMIT, JournalAppend, JournalHit, JournalQuery, JournalRecord, JournalRecordView,
};
use crate::memory::paths::{MemoryCategory, MemoryPath};
use crate::memory::state::MemoryState;

/// Relative path of the internal state file.
const STATE_RELATIVE: &str = "state.json";
const DEFAULT_LIST_LIMIT: usize = 100;
const MAX_LIST_LIMIT: usize = 200;

/// Non-fatal diagnostic collected while loading/recovering memory files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryDiagnostic {
    /// Stable diagnostic kind label.
    pub kind: &'static str,
    /// Optional logical source path (never a real disk path).
    pub logical_path: Option<String>,
    /// Optional 1-based line number.
    pub line: Option<usize>,
    /// Sanitized detail message.
    pub detail: String,
}

impl MemoryDiagnostic {
    fn new(
        kind: &'static str,
        logical_path: Option<String>,
        line: Option<usize>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            logical_path,
            line,
            detail: detail.into(),
        }
    }
}

/// Listed/summarized memory entry metadata (no real disk path).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntrySummary {
    /// Canonical entry id.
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
    /// Pinned marker.
    pub pinned: bool,
    /// User manual marker.
    pub user: bool,
    /// Title.
    pub title: String,
    /// Body snippet.
    pub snippet: String,
    /// Logical file path.
    pub logical_path: String,
    /// 1-based start line.
    pub line_start: usize,
    /// 1-based end line.
    pub line_end: usize,
}

impl From<&LocatedEntry> for EntrySummary {
    fn from(located: &LocatedEntry) -> Self {
        let entry = &located.entry;
        Self {
            id: entry.id.to_canonical_string(),
            category: entry.id.category(),
            date: entry.date.clone(),
            status: entry.status,
            scope: entry.scope.to_canonical_string(),
            origin: entry.origin,
            tags: entry.tags.clone(),
            pinned: entry.pinned,
            user: entry.user,
            title: entry.title.clone(),
            snippet: entry.snippet(120),
            logical_path: located.path.to_logical_string(),
            line_start: located.line_start,
            line_end: located.line_end,
        }
    }
}

/// Full entry detail with logical reference and line range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryDetail {
    /// Complete memory entry.
    pub entry: MemoryEntry,
    /// Logical file path.
    pub logical_path: String,
    /// 1-based start line.
    pub line_start: usize,
    /// 1-based end line.
    pub line_end: usize,
    /// Logical entry reference (`<logical path>#<id>`).
    pub reference: String,
}

/// Summary of one logical memory file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalFileSummary {
    /// Logical file path.
    pub logical_path: String,
    /// Entry category for entry files; `None` for journal files.
    pub category: Option<MemoryCategory>,
    /// Entry IDs ordered by ID (entry files).
    pub entry_ids: Vec<String>,
    /// Journal dates present (journal logical files).
    pub journal_dates: Vec<String>,
}

/// Filter for listing memory entries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntryListQuery {
    /// Optional category filter.
    pub category: Option<MemoryCategory>,
    /// Whether to include non-active entries when no status filter is given.
    pub include_inactive: bool,
    /// Optional explicit status filter.
    pub status: Option<MemoryStatus>,
    /// Optional scope filter.
    pub scope: Option<MemoryScope>,
    /// Optional result limit (default 100, max 200).
    pub limit: Option<usize>,
}

/// Filter for searching active memory entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntrySearchQuery {
    /// Case-insensitive keyword query (whitespace-separated AND tokens).
    pub query: String,
    /// Optional category filter.
    pub category: Option<MemoryCategory>,
    /// Optional result limit (default 50, max 200).
    pub limit: Option<usize>,
    /// Optional current date to exclude expired entries.
    pub today: Option<String>,
}

impl EntrySearchQuery {
    /// Construct a basic search query.
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            category: None,
            limit: None,
            today: None,
        }
    }
}

#[derive(Debug, Clone)]
struct LocatedEntry {
    entry: MemoryEntry,
    path: MemoryPath,
    line_start: usize,
    line_end: usize,
}

#[derive(Debug, Clone)]
struct LocatedJournal {
    record: JournalRecord,
    line: usize,
}

struct StoreInner {
    bot_status: BotStatus,
    state: MemoryState,
    entries: Vec<LocatedEntry>,
    journal: Vec<LocatedJournal>,
    diagnostics: Vec<MemoryDiagnostic>,
    index: DerivedIndex,
    temp_seq: u64,
}

impl StoreInner {
    fn new(bot_status: BotStatus) -> Self {
        Self {
            bot_status,
            state: MemoryState::new(),
            entries: Vec::new(),
            journal: Vec::new(),
            diagnostics: Vec::new(),
            index: DerivedIndex::default(),
            temp_seq: 0,
        }
    }

    fn diagnostics_push(&mut self, diagnostic: MemoryDiagnostic) {
        self.diagnostics.push(diagnostic);
    }

    fn write_text(&mut self, root: &Path, relative: &Path, text: &str) -> MemoryResult<()> {
        atomic_write_text(root, relative, text, &mut self.temp_seq)
    }

    fn apply_staged(&mut self, root: &Path, files: &[(PathBuf, Vec<u8>)]) -> MemoryResult<()> {
        apply_staged_text_files(root, files, &mut self.temp_seq)
    }
}

/// File-backed memory namespace for exactly one Bot.
///
/// The physical root is private and never exposed by any public API or tool
/// result; callers address entries through logical IDs/references only.
pub struct MemoryStore {
    owner_bot_id: BotId,
    root: PathBuf,
    config: MemoryConfig,
    inner: Mutex<StoreInner>,
}

impl MemoryStore {
    /// Open (or initialize) the memory namespace for `bot` under `home`.
    ///
    /// Deleted Bots are rejected by the Bot status gate. Corrupt source files
    /// are diagnosed and quarantined without aborting open; derived index and
    /// state are rebuilt from source files when missing/corrupt.
    pub fn open(home: &Path, bot: &Bot, config: MemoryConfig) -> MemoryResult<Self> {
        config
            .validate()
            .map_err(|error| MemoryError::InvalidConfig(error.to_string()))?;
        if bot.status() != BotStatus::Active {
            return Err(MemoryError::BotInactive);
        }
        let root = crate::memory::atomic::ensure_memory_root(home, bot.id().as_str())?;
        cleanup_stale_temp_files(&root);
        let mut inner = StoreInner::new(bot.status());
        let state_was_loaded = load_state(&root, &mut inner);
        load_entry_files(&root, &config, &mut inner)?;
        load_journal_files(&root, bot.id().as_str(), &config, &mut inner);
        let entries_for_state: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .map(|entry| entry.entry.clone())
            .collect();
        if !state_was_loaded {
            let mut rebuilt = MemoryState::rebuild_from_entries(&entries_for_state);
            // Preserve non-counter fields if a state document was loaded but
            // marked corrupt only for counters? A corrupt document is replaced.
            rebuilt.updated_at_ms = None;
            inner.state = rebuilt;
        } else {
            inner.state.observe_entries(&entries_for_state);
        }
        if let Err(error) = persist_state(&root, &mut inner) {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "state_write_failed",
                Some(STATE_RELATIVE.to_owned()),
                None,
                error.to_string(),
            ));
        }
        refresh_index_on_open(&root, &mut inner);
        Ok(Self {
            owner_bot_id: bot.id().clone(),
            root,
            config,
            inner: Mutex::new(inner),
        })
    }

    /// Owning Bot identifier (logical identity; no physical path disclosure).
    pub fn owner_bot_id(&self) -> &BotId {
        &self.owner_bot_id
    }

    /// Lifecycle gate hook: mark this Bot's memory namespace inaccessible after
    /// Bot deletion. Physical cleanup is deferred.
    pub fn mark_bot_deleted(&self, bot_id: &BotId) -> MemoryResult<()> {
        if bot_id != &self.owner_bot_id {
            return Err(MemoryError::CrossBotAccess);
        }
        let mut inner = self.lock_inner();
        inner.bot_status = BotStatus::Deleted;
        Ok(())
    }

    fn lock_inner(&self) -> MutexGuard<'_, StoreInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn authorize(&self, caller: &Bot) -> MemoryResult<MutexGuard<'_, StoreInner>> {
        if caller.id() != &self.owner_bot_id {
            return Err(MemoryError::CrossBotAccess);
        }
        let inner = self.lock_inner();
        if caller.status() != BotStatus::Active || inner.bot_status != BotStatus::Active {
            return Err(MemoryError::BotInactive);
        }
        Ok(inner)
    }

    /// Return load/recovery diagnostics (logical references only).
    pub fn diagnostics(&self, caller: &Bot) -> MemoryResult<Vec<MemoryDiagnostic>> {
        let inner = self.authorize(caller)?;
        Ok(inner.diagnostics.clone())
    }

    /// Return the current internal state snapshot.
    pub fn state_snapshot(&self, caller: &Bot) -> MemoryResult<MemoryState> {
        let inner = self.authorize(caller)?;
        Ok(inner.state.clone())
    }

    /// Return the current derived index snapshot.
    pub fn index_snapshot(&self, caller: &Bot) -> MemoryResult<DerivedIndex> {
        let inner = self.authorize(caller)?;
        Ok(inner.index.clone())
    }

    /// Rebuild and persist the derived index from source files.
    pub fn rebuild_index(&self, caller: &Bot) -> MemoryResult<DerivedIndex> {
        let mut inner = self.authorize(caller)?;
        let built = build_index(&inner);
        let files = render_index_files(&built)?;
        inner.apply_staged(&self.root, &files)?;
        inner.index = built.clone();
        Ok(built)
    }

    /// List entries matching a filter, excluding protected data? (read-only).
    pub fn list_entries(
        &self,
        caller: &Bot,
        query: &EntryListQuery,
    ) -> MemoryResult<Vec<EntrySummary>> {
        let inner = self.authorize(caller)?;
        let limit = normalize_limit(query.limit, DEFAULT_LIST_LIMIT)?;
        let mut entries: Vec<&LocatedEntry> = inner
            .entries
            .iter()
            .filter(|located| {
                if let Some(category) = query.category
                    && located.entry.id.category() != category
                {
                    return false;
                }
                if let Some(status) = query.status {
                    if located.entry.status != status {
                        return false;
                    }
                } else if !query.include_inactive && located.entry.status != MemoryStatus::Active {
                    return false;
                }
                if let Some(scope) = &query.scope
                    && &located.entry.scope != scope
                {
                    return false;
                }
                true
            })
            .collect();
        entries.sort_by_key(|located| located.entry.id);
        Ok(entries
            .into_iter()
            .take(limit)
            .map(EntrySummary::from)
            .collect())
    }

    /// Search active memory entries by text (deterministic sorting).
    pub fn search_entries(
        &self,
        caller: &Bot,
        query: &EntrySearchQuery,
    ) -> MemoryResult<Vec<EntrySummary>> {
        validate_text_bytes(query.query.as_bytes())?;
        if query.query.chars().count() > 256 {
            return Err(MemoryError::InvalidEntry(
                "search query is too long".to_owned(),
            ));
        }
        if let Some(today) = &query.today
            && !crate::memory::paths::is_valid_date(today)
        {
            return Err(MemoryError::InvalidEntry(
                "search today must be YYYY-MM-DD".to_owned(),
            ));
        }
        let limit = normalize_limit(query.limit, DEFAULT_QUERY_LIMIT)?;
        let inner = self.authorize(caller)?;
        let tokens: Vec<String> = query
            .query
            .split_whitespace()
            .map(|token| token.to_lowercase())
            .collect();
        let mut results: Vec<&LocatedEntry> = inner
            .entries
            .iter()
            .filter(|located| {
                let entry = &located.entry;
                if entry.status != MemoryStatus::Active {
                    return false;
                }
                if let Some(category) = query.category
                    && entry.id.category() != category
                {
                    return false;
                }
                if let (Some(today), Some(expires)) = (&query.today, &entry.expires)
                    && expires.as_str() < today.as_str()
                {
                    return false;
                }
                if tokens.is_empty() {
                    return true;
                }
                let haystack = format!(
                    "{} {} {} {} {}",
                    entry.id.to_canonical_string(),
                    entry.title,
                    entry.body,
                    entry.tags.join(" "),
                    entry.scope.to_canonical_string()
                )
                .to_lowercase();
                tokens.iter().all(|token| haystack.contains(token))
            })
            .collect();
        results.sort_by_key(|located| located.entry.id);
        Ok(results
            .into_iter()
            .take(limit)
            .map(EntrySummary::from)
            .collect())
    }

    /// Read one entry by logical ID or logical reference.
    pub fn read_entry(&self, caller: &Bot, locator: &str) -> MemoryResult<EntryDetail> {
        let (declared_path, id) = parse_entry_locator(locator)?;
        let inner = self.authorize(caller)?;
        let Some(located) = inner.entries.iter().find(|located| located.entry.id == id) else {
            return Err(MemoryError::EntryNotFound(id.to_canonical_string()));
        };
        if let Some(declared_path) = declared_path
            && declared_path != located.path
        {
            return Err(MemoryError::EntryNotFound(id.to_canonical_string()));
        }
        Ok(to_detail(located))
    }

    /// Read all entries stored in one logical entry file (flat or shard).
    pub fn read_file_entries(
        &self,
        caller: &Bot,
        path: &MemoryPath,
    ) -> MemoryResult<Vec<EntryDetail>> {
        if !path.is_entry_file() {
            return Err(MemoryError::InvalidPath(
                "read_file_entries requires an entry file path".to_owned(),
            ));
        }
        let inner = self.authorize(caller)?;
        let mut entries: Vec<&LocatedEntry> = inner
            .entries
            .iter()
            .filter(|located| &located.path == path)
            .collect();
        entries.sort_by_key(|located| located.entry.id);
        Ok(entries.into_iter().map(to_detail).collect())
    }

    /// List logical memory files derived from current entries and journal.
    pub fn list_files(&self, caller: &Bot) -> MemoryResult<Vec<LogicalFileSummary>> {
        let inner = self.authorize(caller)?;
        let mut grouped: BTreeMap<String, (Option<MemoryCategory>, Vec<String>)> = BTreeMap::new();
        for located in &inner.entries {
            let key = located.path.to_logical_string();
            let slot = grouped
                .entry(key)
                .or_insert_with(|| (located.path.category(), Vec::new()));
            slot.1.push(located.entry.id.to_canonical_string());
        }
        let mut files: Vec<LogicalFileSummary> = grouped
            .into_iter()
            .map(|(logical_path, (category, mut entry_ids))| {
                entry_ids.sort();
                LogicalFileSummary {
                    logical_path,
                    category,
                    entry_ids,
                    journal_dates: Vec::new(),
                }
            })
            .collect();
        let mut journal_by_date: BTreeMap<String, usize> = BTreeMap::new();
        for located in &inner.journal {
            *journal_by_date
                .entry(located.record.date.clone())
                .or_insert(0) += 1;
        }
        for date in journal_by_date.into_keys() {
            let logical_path = MemoryPath::Journal { date: date.clone() }.to_logical_string();
            files.push(LogicalFileSummary {
                logical_path,
                category: None,
                entry_ids: Vec::new(),
                journal_dates: vec![date],
            });
        }
        files.sort_by(|left, right| left.logical_path.cmp(&right.logical_path));
        Ok(files)
    }

    /// Append a new entry with a monotonically allocated, non-reused ID.
    pub fn append_entry(&self, caller: &Bot, draft: NewEntry) -> MemoryResult<MemoryEntry> {
        let mut inner = self.authorize(caller)?;
        let target_path = match &draft.path {
            Some(path) => {
                if !path.is_entry_file() || path.category() != Some(draft.category) {
                    return Err(MemoryError::InvalidPath(
                        "entry target path must match entry category".to_owned(),
                    ));
                }
                path.clone()
            }
            None => draft.category.flat_path(),
        };
        let max_existing = inner
            .entries
            .iter()
            .filter(|located| located.entry.id.category() == draft.category)
            .map(|located| u64::from(located.entry.id.number()))
            .max()
            .unwrap_or(0);
        let candidate = inner
            .state
            .next_ids
            .next_for(draft.category)
            .max(max_existing.saturating_add(1))
            .max(1);
        let number = u32::try_from(candidate)
            .map_err(|_| MemoryError::InvalidEntry("entry id space exhausted".to_owned()))?;
        let id = EntryId::new(draft.category, number)?;
        let mut entry = MemoryEntry {
            id,
            date: draft.date,
            status: MemoryStatus::Active,
            scope: draft.scope,
            origin: draft.origin,
            src: draft.src,
            confirmed: draft.confirmed,
            replaces: draft.replaces,
            supersedes: draft.supersedes,
            by: draft.by,
            tags: draft.tags,
            expires: draft.expires,
            pinned: draft.pinned,
            user: draft.user,
            title: draft.title,
            body: draft.body,
        };
        entry.normalize();
        entry.validate(&self.config)?;
        if inner
            .entries
            .iter()
            .any(|located| located.entry.id == entry.id)
        {
            return Err(MemoryError::DuplicateEntryId(
                entry.id.to_canonical_string(),
            ));
        }
        inner
            .state
            .next_ids
            .set_next(draft.category, candidate.saturating_add(1));
        let mut file_entries: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .filter(|located| located.path == target_path)
            .map(|located| located.entry.clone())
            .collect();
        file_entries.sort_by_key(|existing| existing.id);
        file_entries.push(entry.clone());
        let text = serialize_entries_file(&target_path, &file_entries)?;
        inner.write_text(&self.root, &relative_path(&target_path), &text)?;
        replace_path_entries(&mut inner, &target_path, &text, &self.config)?;
        persist_state(&self.root, &mut inner)?;
        persist_index_best_effort(&self.root, &mut inner);
        Ok(entry)
    }

    /// Update an existing entry, enforcing protection and provenance rules.
    ///
    /// `actor` is the flow attempting the mutation: automatic flows (extract/
    /// tidy) must not overwrite or delete protected entries (INV-MEM-8) and
    /// must preserve existing provenance/confirmation references.
    pub fn update_entry(
        &self,
        caller: &Bot,
        actor: MemoryOrigin,
        mut replacement: MemoryEntry,
    ) -> MemoryResult<MemoryEntry> {
        let mut inner = self.authorize(caller)?;
        let Some(existing_index) = inner
            .entries
            .iter()
            .position(|located| located.entry.id == replacement.id)
        else {
            return Err(MemoryError::EntryNotFound(
                replacement.id.to_canonical_string(),
            ));
        };
        let existing = inner.entries[existing_index].clone();
        if existing.entry.is_protected() && actor != MemoryOrigin::User {
            return Err(MemoryError::ProtectedEntry(
                existing.entry.id.to_canonical_string(),
            ));
        }
        if actor != MemoryOrigin::User
            && (replacement.pinned || replacement.user || replacement.origin == MemoryOrigin::User)
        {
            return Err(MemoryError::ProtectedEntry(
                "automatic flow cannot add user/pinned markers".to_owned(),
            ));
        }
        replacement.normalize();
        validate_provenance_preserved(&existing.entry, &replacement)?;
        replacement.validate(&self.config)?;
        let path = existing.path.clone();
        let mut file_entries: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .filter(|located| located.path == path && located.entry.id != replacement.id)
            .map(|located| located.entry.clone())
            .collect();
        file_entries.sort_by_key(|entry| entry.id);
        file_entries.push(replacement.clone());
        let text = serialize_entries_file(&path, &file_entries)?;
        inner.write_text(&self.root, &relative_path(&path), &text)?;
        replace_path_entries(&mut inner, &path, &text, &self.config)?;
        persist_index_best_effort(&self.root, &mut inner);
        Ok(replacement)
    }

    /// Delete an entry, enforcing protected-entry rules (INV-MEM-8).
    pub fn delete_entry(
        &self,
        caller: &Bot,
        actor: MemoryOrigin,
        id: EntryId,
    ) -> MemoryResult<MemoryEntry> {
        let mut inner = self.authorize(caller)?;
        let Some(index) = inner
            .entries
            .iter()
            .position(|located| located.entry.id == id)
        else {
            return Err(MemoryError::EntryNotFound(id.to_canonical_string()));
        };
        let removed = inner.entries[index].clone();
        if removed.entry.is_protected() && actor != MemoryOrigin::User {
            return Err(MemoryError::ProtectedEntry(id.to_canonical_string()));
        }
        let path = removed.path.clone();
        let mut file_entries: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .filter(|located| located.path == path && located.entry.id != id)
            .map(|located| located.entry.clone())
            .collect();
        file_entries.sort_by_key(|entry| entry.id);
        let text = serialize_entries_file(&path, &file_entries)?;
        inner.write_text(&self.root, &relative_path(&path), &text)?;
        replace_path_entries(&mut inner, &path, &text, &self.config)?;
        persist_index_best_effort(&self.root, &mut inner);
        Ok(removed.entry)
    }

    /// Apply a validated multi-file staged rewrite of entry files.
    ///
    /// Used by P3 tidy to rewrite/split/merge files atomically after all
    /// structural/protection checks pass. Journal files are never writable
    /// through this path.
    pub fn apply_staged_text(
        &self,
        caller: &Bot,
        actor: MemoryOrigin,
        files: Vec<(MemoryPath, Vec<u8>)>,
    ) -> MemoryResult<()> {
        let mut inner = self.authorize(caller)?;
        if files.is_empty() {
            return Ok(());
        }
        let mut seen_paths = BTreeSet::new();
        let mut staged_parsed: Vec<(MemoryPath, Vec<MemoryEntry>)> = Vec::new();
        for (path, bytes) in &files {
            if path.is_journal() {
                return Err(MemoryError::ReadOnly("journal"));
            }
            if !seen_paths.insert(path.clone()) {
                return Err(MemoryError::StagedWrite(
                    "duplicate logical path in staged write set".to_owned(),
                ));
            }
            let text = validate_text_bytes(bytes)?.to_owned();
            let parsed = parse_entries_file(path, &text, &self.config);
            if let Some(diagnostic) = parsed.diagnostics.first() {
                return Err(MemoryError::StagedWrite(format!(
                    "staged file {} has malformed entry at line {}: {}",
                    path.to_logical_string(),
                    diagnostic.line,
                    diagnostic.message
                )));
            }
            let category = path.category().ok_or_else(|| {
                MemoryError::InvalidPath("staged file is not an entry file".to_owned())
            })?;
            let entries: Vec<MemoryEntry> = parsed
                .entries
                .into_iter()
                .map(|parsed| parsed.entry)
                .collect();
            for entry in &entries {
                if entry.id.category() != category {
                    return Err(MemoryError::InvalidEntry(
                        "staged entry category does not match file".to_owned(),
                    ));
                }
            }
            staged_parsed.push((path.clone(), entries));
        }
        enforce_staged_rules(&inner, actor, &staged_parsed)?;
        let relative_files: Vec<(PathBuf, Vec<u8>)> = files
            .iter()
            .map(|(path, bytes)| (relative_path(path), bytes.clone()))
            .collect();
        inner.apply_staged(&self.root, &relative_files)?;
        for (path, _) in &staged_parsed {
            let relative = relative_path(path);
            let staged_text = relative_files
                .iter()
                .find(|(candidate, _)| candidate == &relative)
                .and_then(|(_, bytes)| std::str::from_utf8(bytes).ok())
                .ok_or_else(|| MemoryError::StagedWrite("staged text missing".to_owned()))?;
            replace_path_entries(&mut inner, path, staged_text, &self.config)?;
        }
        let entries_for_state: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .map(|entry| entry.entry.clone())
            .collect();
        inner.state.observe_entries(&entries_for_state);
        persist_state(&self.root, &mut inner)?;
        persist_index_best_effort(&self.root, &mut inner);
        Ok(())
    }

    /// Append a journal record idempotently by `(thread_id, turn_id)`.
    pub fn append_journal(
        &self,
        caller: &Bot,
        record: JournalRecord,
    ) -> MemoryResult<JournalAppend> {
        let mut inner = self.authorize(caller)?;
        if record
            .bot_id
            .as_deref()
            .is_some_and(|bot_id| bot_id != self.owner_bot_id.as_str())
        {
            return Err(MemoryError::InvalidJournal(
                "journal record bot_id does not match owning bot".to_owned(),
            ));
        }
        record.validate(&self.config)?;
        if let Some(existing) = inner.journal.iter().find(|located| {
            located.record.thread_id == record.thread_id && located.record.turn_id == record.turn_id
        }) {
            return Ok(JournalAppend::Existing {
                date: existing.record.date.clone(),
                line: existing.line,
                id: existing.record.id.clone(),
            });
        }
        if inner
            .journal
            .iter()
            .any(|located| located.record.id == record.id)
        {
            return Err(MemoryError::InvalidJournal(
                "duplicate journal record id".to_owned(),
            ));
        }
        let path = MemoryPath::Journal {
            date: record.date.clone(),
        };
        let relative = relative_path(&path);
        let existing_text = match read_optional_text(&self.root, &relative) {
            Ok(text) => text,
            Err(error) => {
                if is_content_error(&error) {
                    inner.diagnostics_push(MemoryDiagnostic::new(
                        "journal_file_corrupt",
                        Some(path.to_logical_string()),
                        None,
                        error.to_string(),
                    ));
                    let _ = quarantine_relative(&self.root, &relative);
                    None
                } else {
                    return Err(error);
                }
            }
        };
        let mut bytes = Vec::new();
        if let Some(text) = &existing_text
            && !text.is_empty()
            && !text.ends_with('\n')
        {
            bytes.push(b'\n');
        }
        let line_json = record.to_json_line()?;
        bytes.extend_from_slice(line_json.as_bytes());
        bytes.push(b'\n');
        append_text_bytes(&self.root, &relative, &bytes)?;
        let updated_text = read_optional_text(&self.root, &relative)?.ok_or_else(|| {
            MemoryError::io("read", &std::io::Error::other("journal file missing"))
        })?;
        refresh_journal_day(
            &mut inner,
            &record.date,
            &updated_text,
            &self.config,
            self.owner_bot_id.as_str(),
        );
        inner.state.journal.last_date = Some(record.date.clone());
        inner.state.journal.last_appended_ts = Some(record.ts);
        persist_state(&self.root, &mut inner)?;
        persist_index_best_effort(&self.root, &mut inner);
        let Some(located) = inner
            .journal
            .iter()
            .find(|located| located.record.id == record.id)
        else {
            return Err(MemoryError::InvalidJournal(
                "appended journal record could not be reloaded".to_owned(),
            ));
        };
        Ok(JournalAppend::Appended {
            date: record.date,
            line: located.line,
            id: record.id,
        })
    }

    /// Search journal summaries by date/thread/turn/keyword.
    pub fn search_journal(
        &self,
        caller: &Bot,
        query: &JournalQuery,
    ) -> MemoryResult<Vec<JournalHit>> {
        let limit = query.validate()?;
        let inner = self.authorize(caller)?;
        let mut matches: Vec<&LocatedJournal> = inner
            .journal
            .iter()
            .filter(|located| query.matches(&located.record))
            .collect();
        matches.sort_by(|left, right| {
            (&left.record.date, left.line, &left.record.id).cmp(&(
                &right.record.date,
                right.line,
                &right.record.id,
            ))
        });
        Ok(matches
            .into_iter()
            .take(limit)
            .map(|located| {
                let record = &located.record;
                JournalHit {
                    id: record.id.clone(),
                    date: record.date.clone(),
                    line: located.line,
                    logical_path: MemoryPath::Journal {
                        date: record.date.clone(),
                    }
                    .to_logical_string(),
                    ts: record.ts,
                    kind: record.kind.clone(),
                    thread_id: record.thread_id.clone(),
                    turn_id: record.turn_id.clone(),
                    summary: record.summary.clone(),
                    outcome: record.outcome.clone(),
                    message_ids: record.message_ids.clone(),
                    source_refs: record.source_refs.clone(),
                }
            })
            .collect())
    }

    /// Read full journal records matching a query (optionally one line).
    pub fn read_journal(
        &self,
        caller: &Bot,
        query: &JournalQuery,
        line: Option<usize>,
    ) -> MemoryResult<Vec<JournalRecordView>> {
        let limit = query.validate()?;
        if line == Some(0) {
            return Err(MemoryError::InvalidJournal(
                "journal line must be >= 1".to_owned(),
            ));
        }
        let inner = self.authorize(caller)?;
        let mut matches: Vec<&LocatedJournal> = inner
            .journal
            .iter()
            .filter(|located| {
                query.matches(&located.record) && line.is_none_or(|target| located.line == target)
            })
            .collect();
        matches.sort_by(|left, right| {
            (&left.record.date, left.line).cmp(&(&right.record.date, right.line))
        });
        Ok(matches
            .into_iter()
            .take(limit)
            .map(|located| JournalRecordView {
                record: located.record.clone(),
                logical_path: MemoryPath::Journal {
                    date: located.record.date.clone(),
                }
                .to_logical_string(),
                line: located.line,
            })
            .collect())
    }
}

fn to_detail(located: &LocatedEntry) -> EntryDetail {
    let logical_path = located.path.to_logical_string();
    EntryDetail {
        entry: located.entry.clone(),
        reference: format!("{logical_path}#{}", located.entry.id),
        logical_path,
        line_start: located.line_start,
        line_end: located.line_end,
    }
}

fn normalize_limit(limit: Option<usize>, default: usize) -> MemoryResult<usize> {
    let limit = limit.unwrap_or(default);
    if limit == 0 {
        return Err(MemoryError::InvalidEntry("limit must be > 0".to_owned()));
    }
    Ok(limit.min(MAX_LIST_LIMIT))
}

fn validate_provenance_preserved(
    existing: &MemoryEntry,
    replacement: &MemoryEntry,
) -> MemoryResult<()> {
    for old in &existing.src {
        if !replacement.src.contains(old) {
            return Err(MemoryError::ProvenanceLoss(
                "src reference was dropped".to_owned(),
            ));
        }
    }
    for old in &existing.confirmed {
        if !replacement.confirmed.contains(old) {
            return Err(MemoryError::ProvenanceLoss(
                "confirmation reference was dropped".to_owned(),
            ));
        }
    }
    Ok(())
}

fn enforce_staged_rules(
    inner: &StoreInner,
    actor: MemoryOrigin,
    staged: &[(MemoryPath, Vec<MemoryEntry>)],
) -> MemoryResult<()> {
    let staged_paths: BTreeSet<MemoryPath> = staged.iter().map(|(path, _)| path.clone()).collect();
    let mut seen_ids: BTreeMap<EntryId, MemoryPath> = BTreeMap::new();
    for located in &inner.entries {
        if !staged_paths.contains(&located.path) {
            seen_ids.insert(located.entry.id, located.path.clone());
        }
    }
    for (path, entries) in staged {
        for entry in entries {
            if seen_ids.insert(entry.id, path.clone()).is_some() {
                return Err(MemoryError::DuplicateEntryId(
                    entry.id.to_canonical_string(),
                ));
            }
        }
    }
    if actor == MemoryOrigin::User {
        return Ok(());
    }
    for located in &inner.entries {
        if !staged_paths.contains(&located.path) {
            continue;
        }
        let replacement = staged
            .iter()
            .filter(|(path, _)| path == &located.path)
            .flat_map(|(_, entries)| entries.iter())
            .find(|entry| entry.id == located.entry.id);
        match replacement {
            Some(replacement) => {
                if located.entry.is_protected() && replacement != &located.entry {
                    return Err(MemoryError::ProtectedEntry(
                        located.entry.id.to_canonical_string(),
                    ));
                }
                validate_provenance_preserved(&located.entry, replacement)?;
                if replacement.is_protected()
                    && (replacement.pinned != located.entry.pinned
                        || replacement.user != located.entry.user
                        || replacement.origin == MemoryOrigin::User
                            && located.entry.origin != MemoryOrigin::User)
                {
                    return Err(MemoryError::ProtectedEntry(
                        "automatic flow cannot add user/pinned markers".to_owned(),
                    ));
                }
            }
            None => {
                if located.entry.is_protected() {
                    return Err(MemoryError::ProtectedEntry(
                        located.entry.id.to_canonical_string(),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn replace_path_entries(
    inner: &mut StoreInner,
    path: &MemoryPath,
    text: &str,
    config: &MemoryConfig,
) -> MemoryResult<()> {
    let parsed = parse_entries_file(path, text, config);
    if let Some(diagnostic) = parsed.diagnostics.first() {
        return Err(MemoryError::InvalidEntry(format!(
            "serialized entry file {} is malformed at line {}: {}",
            path.to_logical_string(),
            diagnostic.line,
            diagnostic.message
        )));
    }
    inner.entries.retain(|located| &located.path != path);
    for parsed_entry in parsed.entries {
        inner.entries.push(LocatedEntry {
            entry: parsed_entry.entry,
            path: path.clone(),
            line_start: parsed_entry.line_start,
            line_end: parsed_entry.line_end,
        });
    }
    inner.entries.sort_by_key(|located| located.entry.id);
    Ok(())
}

fn load_state(root: &Path, inner: &mut StoreInner) -> bool {
    let relative = Path::new(STATE_RELATIVE);
    match read_optional_text(root, relative) {
        Ok(None) => false,
        Ok(Some(text)) => match MemoryState::parse(&text) {
            Ok(state) => {
                inner.state = state;
                true
            }
            Err(error) => {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "state_corrupt",
                    Some(STATE_RELATIVE.to_owned()),
                    None,
                    error,
                ));
                let _ = quarantine_relative(root, relative);
                inner.state = MemoryState::new();
                false
            }
        },
        Err(error) => {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "state_corrupt",
                Some(STATE_RELATIVE.to_owned()),
                None,
                error.to_string(),
            ));
            if is_content_error(&error) {
                let _ = quarantine_relative(root, relative);
            }
            inner.state = MemoryState::new();
            false
        }
    }
}

fn load_entry_files(
    root: &Path,
    config: &MemoryConfig,
    inner: &mut StoreInner,
) -> MemoryResult<()> {
    let mut seen_ids: BTreeMap<EntryId, MemoryPath> = BTreeMap::new();
    for category in MemoryCategory::ALL {
        let flat_path = MemoryPath::Flat(category);
        load_one_entry_file(root, &flat_path, config, inner, &mut seen_ids);
    }
    for category in MemoryCategory::ALL {
        let dir_relative = PathBuf::from(category.store_name());
        let dir_path = match resolve_existing_dir_secure(root, &dir_relative) {
            Ok(Some(path)) => path,
            Ok(None) => continue,
            Err(error) => {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "symlink_skipped",
                    Some(format!("{}/", category.store_name())),
                    None,
                    error.to_string(),
                ));
                continue;
            }
        };
        let mut files: Vec<String> = match std::fs::read_dir(&dir_path) {
            Ok(entries) => entries
                .flatten()
                .filter_map(|entry| entry.file_name().into_string().ok())
                .collect(),
            Err(error) => {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "entry_file_corrupt",
                    Some(format!("{}/", category.store_name())),
                    None,
                    MemoryError::io("read_dir", &error).to_string(),
                ));
                continue;
            }
        };
        files.sort();
        for file_name in files {
            let Some(name) = file_name.strip_suffix(".md") else {
                continue;
            };
            if crate::memory::paths::validate_shard_name(name).is_err() {
                continue;
            }
            let path = MemoryPath::Shard {
                category,
                name: name.to_owned(),
            };
            load_one_entry_file(root, &path, config, inner, &mut seen_ids);
        }
    }
    Ok(())
}

fn load_one_entry_file(
    root: &Path,
    path: &MemoryPath,
    config: &MemoryConfig,
    inner: &mut StoreInner,
    seen_ids: &mut BTreeMap<EntryId, MemoryPath>,
) {
    let relative = relative_path(path);
    let text = match read_optional_text(root, &relative) {
        Ok(Some(text)) => text,
        Ok(None) => return,
        Err(error) => {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "entry_file_corrupt",
                Some(path.to_logical_string()),
                None,
                error.to_string(),
            ));
            if is_content_error(&error) {
                let _ = quarantine_relative(root, &relative);
            }
            return;
        }
    };
    let parsed = parse_entries_file(path, &text, config);
    for diagnostic in parsed.diagnostics {
        inner.diagnostics_push(MemoryDiagnostic::new(
            "entry_parse",
            Some(path.to_logical_string()),
            Some(diagnostic.line),
            diagnostic.message,
        ));
    }
    for parsed_entry in parsed.entries {
        if let Some(existing_path) = seen_ids.get(&parsed_entry.entry.id) {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "entry_duplicate_id",
                Some(path.to_logical_string()),
                Some(parsed_entry.line_start),
                format!(
                    "duplicate id {} (first seen in {})",
                    parsed_entry.entry.id,
                    existing_path.to_logical_string()
                ),
            ));
            continue;
        }
        seen_ids.insert(parsed_entry.entry.id, path.clone());
        inner.entries.push(LocatedEntry {
            entry: parsed_entry.entry,
            path: path.clone(),
            line_start: parsed_entry.line_start,
            line_end: parsed_entry.line_end,
        });
    }
}

fn load_journal_files(
    root: &Path,
    owner_bot_id: &str,
    config: &MemoryConfig,
    inner: &mut StoreInner,
) {
    let dir_relative = PathBuf::from("journal");
    let dir_path = match resolve_existing_dir_secure(root, &dir_relative) {
        Ok(Some(path)) => path,
        Ok(None) => return,
        Err(error) => {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "symlink_skipped",
                Some("journal/".to_owned()),
                None,
                error.to_string(),
            ));
            return;
        }
    };
    let mut files: Vec<String> = match std::fs::read_dir(&dir_path) {
        Ok(entries) => entries
            .flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect(),
        Err(error) => {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "journal_file_corrupt",
                Some("journal/".to_owned()),
                None,
                MemoryError::io("read_dir", &error).to_string(),
            ));
            return;
        }
    };
    files.sort();
    for file_name in files {
        let Some(date) = file_name.strip_suffix(".jsonl") else {
            continue;
        };
        if !crate::memory::paths::is_valid_date(date) {
            continue;
        }
        let path = MemoryPath::Journal {
            date: date.to_owned(),
        };
        let relative = relative_path(&path);
        let text = match read_optional_text(root, &relative) {
            Ok(Some(text)) => text,
            Ok(None) => continue,
            Err(error) => {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "journal_file_corrupt",
                    Some(path.to_logical_string()),
                    None,
                    error.to_string(),
                ));
                if is_content_error(&error) {
                    let _ = quarantine_relative(root, &relative);
                }
                continue;
            }
        };
        refresh_journal_day(inner, date, &text, config, owner_bot_id);
    }
    inner.journal.sort_by(|left, right| {
        (&left.record.date, left.line).cmp(&(&right.record.date, right.line))
    });
}

fn refresh_journal_day(
    inner: &mut StoreInner,
    date: &str,
    text: &str,
    config: &MemoryConfig,
    owner_bot_id: &str,
) {
    inner.journal.retain(|located| located.record.date != date);
    let logical_path = MemoryPath::Journal {
        date: date.to_owned(),
    }
    .to_logical_string();
    let lines: Vec<&str> = text.split('\n').collect();
    let trailing_partial = !text.is_empty() && !text.ends_with('\n');
    let line_count = if text.ends_with('\n') {
        lines.len().saturating_sub(1)
    } else {
        lines.len()
    };
    for (index, line) in lines.iter().take(line_count).enumerate() {
        let line_number = index + 1;
        if line.is_empty() {
            continue;
        }
        if trailing_partial && line_number == line_count {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "journal_bad_line",
                Some(logical_path.clone()),
                Some(line_number),
                "truncated trailing line skipped".to_owned(),
            ));
            continue;
        }
        let record = match JournalRecord::parse(line, config) {
            Ok(record) => record,
            Err(error) => {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "journal_bad_line",
                    Some(logical_path.clone()),
                    Some(line_number),
                    error,
                ));
                continue;
            }
        };
        if record.date != date {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "journal_bad_line",
                Some(logical_path.clone()),
                Some(line_number),
                "journal record date does not match file date".to_owned(),
            ));
            continue;
        }
        if let Some(bot_id) = &record.bot_id
            && bot_id != owner_bot_id
        {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "journal_bot_mismatch",
                Some(logical_path.clone()),
                Some(line_number),
                "journal record belongs to another bot".to_owned(),
            ));
            continue;
        }
        if inner.journal.iter().any(|located| {
            located.record.thread_id == record.thread_id && located.record.turn_id == record.turn_id
        }) {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "journal_duplicate",
                Some(logical_path.clone()),
                Some(line_number),
                "duplicate (thread_id, turn_id) record skipped".to_owned(),
            ));
            continue;
        }
        if inner
            .journal
            .iter()
            .any(|located| located.record.id == record.id)
        {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "journal_duplicate",
                Some(logical_path.clone()),
                Some(line_number),
                "duplicate journal record id skipped".to_owned(),
            ));
            continue;
        }
        inner.journal.push(LocatedJournal {
            record,
            line: line_number,
        });
    }
    inner.journal.sort_by(|left, right| {
        (&left.record.date, left.line).cmp(&(&right.record.date, right.line))
    });
}

fn build_index(inner: &StoreInner) -> DerivedIndex {
    let entries = inner
        .entries
        .iter()
        .map(|located| {
            EntryIndexRecord::from_entry(
                &located.entry,
                &located.path,
                located.line_start,
                located.line_end,
            )
        })
        .collect();
    let journal = inner
        .journal
        .iter()
        .map(|located| JournalIndexRecord::from_record(&located.record, located.line))
        .collect();
    DerivedIndex::new(entries, journal)
}

fn render_index_files(index: &DerivedIndex) -> MemoryResult<Vec<(PathBuf, Vec<u8>)>> {
    let files = index.render_files()?;
    Ok(files
        .into_iter()
        .map(|(relative, text)| (PathBuf::from(relative), text.into_bytes()))
        .collect())
}

fn index_matches_persisted(root: &Path, built: &DerivedIndex) -> bool {
    let entries = read_optional_text(root, Path::new(ENTRY_INDEX_FILE));
    let journal = read_optional_text(root, Path::new(JOURNAL_INDEX_FILE));
    let manifest = read_optional_text(root, Path::new(INDEX_MANIFEST_FILE));
    let (Ok(Some(entries)), Ok(Some(journal)), Ok(Some(manifest))) = (entries, journal, manifest)
    else {
        return false;
    };
    match DerivedIndex::parse_files(&entries, &journal, &manifest) {
        Ok(parsed) => parsed == *built,
        Err(_) => false,
    }
}

fn refresh_index_on_open(root: &Path, inner: &mut StoreInner) {
    let built = build_index(inner);
    if index_matches_persisted(root, &built) {
        inner.index = built;
        return;
    }
    inner.diagnostics_push(MemoryDiagnostic::new(
        "index_rebuilt",
        Some("index/".to_owned()),
        None,
        "derived index missing, stale, or corrupt; rebuilt from memory files".to_owned(),
    ));
    match render_index_files(&built) {
        Ok(files) => {
            if let Err(error) = inner.apply_staged(root, &files) {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "index_write_failed",
                    Some("index/".to_owned()),
                    None,
                    error.to_string(),
                ));
            }
        }
        Err(error) => {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "index_write_failed",
                Some("index/".to_owned()),
                None,
                error.to_string(),
            ));
        }
    }
    inner.index = built;
}

fn persist_index_best_effort(root: &Path, inner: &mut StoreInner) {
    let built = build_index(inner);
    inner.index = built.clone();
    match render_index_files(&built) {
        Ok(files) => {
            if let Err(error) = inner.apply_staged(root, &files) {
                inner.diagnostics_push(MemoryDiagnostic::new(
                    "index_write_failed",
                    Some("index/".to_owned()),
                    None,
                    error.to_string(),
                ));
            }
        }
        Err(error) => {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "index_write_failed",
                Some("index/".to_owned()),
                None,
                error.to_string(),
            ));
        }
    }
}

fn persist_state(root: &Path, inner: &mut StoreInner) -> MemoryResult<()> {
    let text = inner.state.to_json()?;
    inner.write_text(root, Path::new(STATE_RELATIVE), &text)
}

fn is_content_error(error: &MemoryError) -> bool {
    matches!(
        error,
        MemoryError::InvalidUtf8
            | MemoryError::BinaryContent
            | MemoryError::TooLarge(_)
            | MemoryError::InvalidPath(_)
    )
}
