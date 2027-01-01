//! Per-Bot file-backed memory store: load/recover, single-writer serialization,
//! atomic writes, protection rules, derived index, journal, and read-only
//! query APIs.
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use agos_domain::{Bot, BotId, BotStatus};

use crate::memory::atomic::{
    BackupOutcome, MAX_FILE_BYTES, append_text_bytes, apply_staged_text_files,
    apply_staged_text_files_unbounded, backup_relative, cleanup_stale_temp_files,
    file_ends_with_newline, quarantine_relative, read_optional_text, read_optional_text_unbounded,
    relative_path, resolve_existing_dir_secure, resolve_secure, tighten_memory_tree_permissions,
    validate_text_bytes,
};
use crate::memory::config::MemoryConfig;
use crate::memory::entry::{
    EntryId, MemoryEntry, MemoryOrigin, MemoryScope, MemoryStatus, NewEntry, ParsedEntry,
    parse_entries_file, parse_entry_locator, serialize_entries_file,
};
use crate::memory::error::{MemoryError, MemoryResult};
use crate::memory::index::{
    DerivedIndex, ENTRY_INDEX_FILE, EntryIndexRecord, INDEX_MANIFEST_FILE, IndexManifest,
    JournalIndexMeta, JournalIndexRecord, JournalKeyRecord, journal_index_file, journal_keys_file,
    render_entry_index, render_journal_day_index, render_journal_day_keys,
};
use crate::memory::journal::{
    DEFAULT_QUERY_LIMIT, JournalAppend, JournalHit, JournalQuery, JournalRecord, JournalRecordView,
};
use crate::memory::paths::{MemoryCategory, MemoryPath, is_valid_date};
use crate::memory::state::MemoryState;

/// Relative path of the internal state file.
const STATE_RELATIVE: &str = "state.json";
const DEFAULT_LIST_LIMIT: usize = 100;
const MAX_LIST_LIMIT: usize = 200;
/// Maximum number of lazily loaded journal day files kept in memory.
const JOURNAL_CACHE_MAX_DAYS: usize = 4;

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

/// Lightweight derived index summary that does not read journal day files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSummary {
    /// Number of entry index records.
    pub entry_count: usize,
    /// Journal dates discovered on disk (no journal contents loaded).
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

#[derive(Debug, Clone, Default)]
struct CachedJournalDay {
    records: Vec<LocatedJournal>,
    raw_line_count: usize,
    trailing_partial: bool,
    exists: bool,
}

struct StoreInner {
    bot_status: BotStatus,
    state: MemoryState,
    entries: Vec<LocatedEntry>,
    journal_dates: BTreeSet<String>,
    journal_cache: BTreeMap<String, CachedJournalDay>,
    journal_cache_lru: VecDeque<String>,
    journal_diagnostics: BTreeMap<String, Vec<MemoryDiagnostic>>,
    diagnostics: Vec<MemoryDiagnostic>,
    temp_seq: u64,
}

impl StoreInner {
    fn new(bot_status: BotStatus) -> Self {
        Self {
            bot_status,
            state: MemoryState::new(),
            entries: Vec::new(),
            journal_dates: BTreeSet::new(),
            journal_cache: BTreeMap::new(),
            journal_cache_lru: VecDeque::new(),
            journal_diagnostics: BTreeMap::new(),
            diagnostics: Vec::new(),
            temp_seq: 0,
        }
    }

    fn diagnostics_push(&mut self, diagnostic: MemoryDiagnostic) {
        self.diagnostics.push(diagnostic);
    }

    fn all_diagnostics(&self) -> Vec<MemoryDiagnostic> {
        let mut all = self.diagnostics.clone();
        for diagnostics in self.journal_diagnostics.values() {
            all.extend(diagnostics.iter().cloned());
        }
        all
    }

    fn apply_staged(&mut self, root: &Path, files: &[(PathBuf, Vec<u8>)]) -> MemoryResult<()> {
        apply_staged_text_files(root, files, &mut self.temp_seq)
    }

    fn apply_derived_staged(
        &mut self,
        root: &Path,
        files: &[(PathBuf, Vec<u8>)],
    ) -> MemoryResult<()> {
        apply_staged_text_files_unbounded(root, files, &mut self.temp_seq)
    }

    fn touch_journal_cache(&mut self, date: &str) {
        if !self.journal_cache.contains_key(date) {
            return;
        }
        self.journal_cache_lru.retain(|cached| cached != date);
        self.journal_cache_lru.push_back(date.to_owned());
    }

    fn insert_journal_cache(&mut self, date: &str, day: CachedJournalDay) {
        self.journal_cache.insert(date.to_owned(), day);
        self.touch_journal_cache(date);
        while self.journal_cache_lru.len() > JOURNAL_CACHE_MAX_DAYS {
            if let Some(evicted) = self.journal_cache_lru.pop_front() {
                self.journal_cache.remove(&evicted);
            }
        }
    }

    fn ensure_journal_day(
        &mut self,
        root: &Path,
        config: &MemoryConfig,
        owner_bot_id: &str,
        date: &str,
    ) -> MemoryResult<bool> {
        if self.journal_cache.contains_key(date) {
            self.touch_journal_cache(date);
            return Ok(true);
        }
        let mut loaded = match load_journal_day_from_disk(root, date, config, owner_bot_id) {
            Ok(day) => day,
            Err(error) => {
                let logical_path = format!("journal/{date}.jsonl");
                if is_content_error(&error) {
                    let relative = relative_path(&MemoryPath::Journal {
                        date: date.to_owned(),
                    });
                    let _ = quarantine_relative(root, &relative);
                    self.journal_dates.remove(date);
                    remove_journal_day_derived_files(root, date);
                    let diagnostics = vec![MemoryDiagnostic::new(
                        "journal_file_corrupt",
                        Some(logical_path),
                        None,
                        error.to_string(),
                    )];
                    self.journal_diagnostics
                        .insert(date.to_owned(), diagnostics);
                    self.insert_journal_cache(date, CachedJournalDay::default());
                    cleanup_orphan_journal_index_files(root, &self.journal_dates);
                    let _ = persist_entry_index_best_effort(root, self);
                    return Ok(true);
                }
                // Transient/non-content I/O errors are diagnosed but not
                // cached so a later query/append can retry.
                let diagnostic = MemoryDiagnostic::new(
                    "journal_file_io_error",
                    Some(logical_path),
                    None,
                    error.to_string(),
                );
                let entry = self.journal_diagnostics.entry(date.to_owned()).or_default();
                if !entry.contains(&diagnostic) {
                    entry.push(diagnostic);
                }
                return Ok(false);
            }
        };
        let loaded_raw_lines = loaded.raw_line_count;
        let (records, cross_diagnostics) =
            filter_cross_date_duplicates(root, config, owner_bot_id, self, date, loaded.records);
        loaded.records = records;
        loaded.diagnostics.extend(cross_diagnostics);
        if !loaded.diagnostics.is_empty() {
            self.journal_diagnostics
                .insert(date.to_owned(), loaded.diagnostics.clone());
        } else {
            self.journal_diagnostics.remove(date);
        }
        let loaded_exists = loaded.exists;
        if loaded_exists {
            self.journal_dates.insert(date.to_owned());
        } else {
            self.journal_dates.remove(date);
        }
        let records_for_index = loaded.records.clone();
        let cached = CachedJournalDay {
            records: loaded.records,
            raw_line_count: loaded.raw_line_count,
            trailing_partial: loaded.trailing_partial,
            exists: loaded.exists,
        };
        self.insert_journal_cache(date, cached);
        if loaded_exists {
            persist_journal_day_index_best_effort(
                root,
                self,
                date,
                &records_for_index,
                loaded_raw_lines,
            );
        }
        Ok(true)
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
        // Tighten permissions of pre-existing memory directories/files too.
        tighten_memory_tree_permissions(&root);
        let mut inner = StoreInner::new(bot.status());
        let original_state_text = load_state(&root, &mut inner);
        let state_was_loaded = original_state_text.is_some();
        load_entry_files(&root, &config, &mut inner)?;
        discover_journal_files(&root, &mut inner);
        let entries_for_state: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .map(|entry| entry.entry.clone())
            .collect();
        if !state_was_loaded {
            let mut rebuilt = MemoryState::rebuild_from_entries(&entries_for_state);
            rebuilt.updated_at_ms = None;
            inner.state = rebuilt;
        } else {
            inner.state.observe_entries(&entries_for_state);
        }
        let state_text = inner.state.to_json()?;
        if original_state_text.as_deref() != Some(state_text.as_str())
            && let Err(error) = inner.apply_staged(
                &root,
                &[(PathBuf::from(STATE_RELATIVE), state_text.into_bytes())],
            )
        {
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
        Ok(inner.all_diagnostics())
    }

    /// Return the current internal state snapshot.
    pub fn state_snapshot(&self, caller: &Bot) -> MemoryResult<MemoryState> {
        let inner = self.authorize(caller)?;
        Ok(inner.state.clone())
    }

    /// Return a lightweight index summary without loading journal day files.
    pub fn index_summary(&self, caller: &Bot) -> MemoryResult<IndexSummary> {
        let inner = self.authorize(caller)?;
        Ok(IndexSummary {
            entry_count: inner.entries.len(),
            journal_dates: inner.journal_dates.iter().cloned().collect(),
        })
    }

    /// Return a full derived index snapshot; journal day files are loaded
    /// lazily one date at a time with a bounded cache (this explicit full
    /// snapshot necessarily touches all dates).
    pub fn index_snapshot(&self, caller: &Bot) -> MemoryResult<DerivedIndex> {
        let mut inner = self.authorize(caller)?;
        let entry_records = build_entry_index_records(&inner);
        let dates: Vec<String> = inner.journal_dates.iter().cloned().collect();
        let mut journal = Vec::new();
        for date in dates {
            if !inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )? {
                continue;
            }
            if let Some(day) = inner.journal_cache.get(&date) {
                for located in &day.records {
                    journal.push(JournalIndexRecord::from_record(
                        &located.record,
                        located.line,
                    ));
                }
            }
        }
        Ok(DerivedIndex::new(entry_records, journal))
    }

    /// Rebuild and persist the full derived index from source files.
    pub fn rebuild_index(&self, caller: &Bot) -> MemoryResult<DerivedIndex> {
        let mut inner = self.authorize(caller)?;
        let entry_records = build_entry_index_records(&inner);
        let dates: Vec<String> = inner.journal_dates.iter().cloned().collect();
        let mut journal = Vec::new();
        for date in dates {
            if !inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )? {
                continue;
            }
            if let Some(day) = inner.journal_cache.get(&date) {
                let raw_lines = day.raw_line_count;
                let records = day.records.clone();
                persist_journal_day_index_best_effort(
                    &self.root, &mut inner, &date, &records, raw_lines,
                );
                for located in &records {
                    journal.push(JournalIndexRecord::from_record(
                        &located.record,
                        located.line,
                    ));
                }
            }
        }
        let built = DerivedIndex::new(entry_records, journal);
        cleanup_orphan_journal_index_files(&self.root, &inner.journal_dates);
        let files = render_entry_manifest_files(&inner, &built.entries)?;
        inner.apply_derived_staged(&self.root, &files)?;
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
        for date in &inner.journal_dates {
            let logical_path = MemoryPath::Journal { date: date.clone() }.to_logical_string();
            files.push(LogicalFileSummary {
                logical_path,
                category: None,
                entry_ids: Vec::new(),
                journal_dates: vec![date.clone()],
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
        let mut new_state = inner.state.clone();
        let existing_for_state: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .map(|located| located.entry.clone())
            .collect();
        new_state.observe_entries(&existing_for_state);
        new_state.observe_entries(std::iter::once(&entry));
        new_state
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
        apply_entry_batch(
            &self.root,
            &mut inner,
            &self.config,
            vec![(target_path, text)],
            new_state,
        )?;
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
        let mut new_state = inner.state.clone();
        let mut all_after: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .map(|located| located.entry.clone())
            .filter(|entry| entry.id != replacement.id)
            .collect();
        all_after.push(replacement.clone());
        new_state.observe_entries(&all_after);
        apply_entry_batch(
            &self.root,
            &mut inner,
            &self.config,
            vec![(path, text)],
            new_state,
        )?;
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
        let mut new_state = inner.state.clone();
        let all_after: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .map(|located| located.entry.clone())
            .filter(|entry| entry.id != id)
            .collect();
        new_state.observe_entries(&all_after);
        apply_entry_batch(
            &self.root,
            &mut inner,
            &self.config,
            vec![(path, text)],
            new_state,
        )?;
        Ok(removed.entry)
    }

    /// Apply a validated multi-file staged rewrite of entry files.
    ///
    /// Used by P3 tidy to rewrite/split/merge files atomically after all
    /// structural/protection checks pass. Journal files are never writable
    /// through this path. Non-entry prose lines in staged files are allowed and
    /// written verbatim (P3 index/instruction prose); malformed entry lines are
    /// rejected. Entry files and `state.json` are replaced as one staged batch.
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
        let mut staged_parsed: Vec<(MemoryPath, Vec<ParsedEntry>)> = Vec::new();
        let mut staged_texts: Vec<(MemoryPath, String)> = Vec::new();
        for (path, bytes) in files {
            if path.is_journal() {
                return Err(MemoryError::ReadOnly("journal"));
            }
            if !seen_paths.insert(path.clone()) {
                return Err(MemoryError::StagedWrite(
                    "duplicate logical path in staged write set".to_owned(),
                ));
            }
            let text = validate_text_bytes(&bytes)?.to_owned();
            let parsed = parse_entries_file(&path, &text, &self.config);
            if let Some(diagnostic) = parsed
                .diagnostics
                .iter()
                .find(|diag| diag.is_malformed_entry())
            {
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
            for parsed_entry in &parsed.entries {
                if parsed_entry.entry.id.category() != category {
                    return Err(MemoryError::InvalidEntry(
                        "staged entry category does not match file".to_owned(),
                    ));
                }
            }
            staged_parsed.push((path.clone(), parsed.entries));
            staged_texts.push((path, text));
        }
        enforce_staged_rules(&inner, actor, &staged_parsed)?;
        let mut new_state = inner.state.clone();
        let staged_paths: BTreeSet<MemoryPath> =
            staged_parsed.iter().map(|(path, _)| path.clone()).collect();
        let mut all_after: Vec<MemoryEntry> = inner
            .entries
            .iter()
            .filter(|located| !staged_paths.contains(&located.path))
            .map(|located| located.entry.clone())
            .collect();
        for (_, entries) in &staged_parsed {
            all_after.extend(entries.iter().map(|parsed| parsed.entry.clone()));
        }
        new_state.observe_entries(&all_after);
        apply_entry_batch(
            &self.root,
            &mut inner,
            &self.config,
            staged_texts,
            new_state,
        )?;
        Ok(())
    }

    /// Append a journal record idempotently by `(thread_id, turn_id)`.
    ///
    /// Only the target date shard is loaded/checked lazily. The new line is
    /// parsed directly into the bounded in-memory day cache and its per-day
    /// derived index is updated without re-reading the whole journal file.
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
        let date = record.date.clone();
        let loaded = inner.ensure_journal_day(
            &self.root,
            &self.config,
            self.owner_bot_id.as_str(),
            &date,
        )?;
        if !loaded || !inner.journal_cache.contains_key(&date) {
            return Err(MemoryError::Unavailable(
                "journal day could not be loaded for append; retry later",
            ));
        }
        match find_global_journal_conflict(
            &self.root,
            &self.config,
            self.owner_bot_id.as_str(),
            &mut inner,
            &record.thread_id,
            &record.turn_id,
            &record.id,
        )? {
            GlobalJournalConflict::Existing {
                date: existing_date,
                line,
                id,
            } => {
                return Ok(JournalAppend::Existing {
                    date: existing_date,
                    line,
                    id,
                });
            }
            GlobalJournalConflict::DuplicateId { date: _ } => {
                return Err(MemoryError::InvalidJournal(
                    "duplicate journal record id".to_owned(),
                ));
            }
            GlobalJournalConflict::None => {}
        }
        let path = MemoryPath::Journal { date: date.clone() };
        let relative = relative_path(&path);
        let ends_with_newline = file_ends_with_newline(&self.root, &relative)?;
        let mut bytes = Vec::new();
        if !ends_with_newline {
            bytes.push(b'\n');
        }
        let line_json = record.to_json_line()?;
        bytes.extend_from_slice(line_json.as_bytes());
        bytes.push(b'\n');
        let previous_raw_lines = inner
            .journal_cache
            .get(&date)
            .map_or(0, |day| day.raw_line_count);
        let new_line_number = previous_raw_lines + 1;
        append_text_bytes(&self.root, &relative, &bytes)?;
        let new_located = LocatedJournal {
            record: record.clone(),
            line: new_line_number,
        };
        if let Some(day) = inner.journal_cache.get_mut(&date) {
            day.records.push(new_located);
            day.records.sort_by_key(|located| located.line);
            day.raw_line_count = new_line_number;
            day.trailing_partial = false;
            day.exists = true;
        }
        inner.touch_journal_cache(&date);
        inner.journal_dates.insert(date.clone());
        inner.state.journal.last_date = Some(date.clone());
        inner.state.journal.last_appended_ts = Some(record.ts);
        let state_text = inner.state.to_json()?;
        if let Err(error) = inner.apply_staged(
            &self.root,
            &[(PathBuf::from(STATE_RELATIVE), state_text.into_bytes())],
        ) {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "state_write_failed",
                Some(STATE_RELATIVE.to_owned()),
                None,
                error.to_string(),
            ));
        }
        let day_records = inner
            .journal_cache
            .get(&date)
            .map(|day| day.records.clone())
            .unwrap_or_default();
        persist_journal_day_index_best_effort(
            &self.root,
            &mut inner,
            &date,
            &day_records,
            new_line_number,
        );
        let _ = persist_entry_index_best_effort(&self.root, &mut inner);
        Ok(JournalAppend::Appended {
            date,
            line: new_line_number,
            id: record.id,
        })
    }

    fn selected_journal_dates(inner: &StoreInner, query: &JournalQuery) -> Vec<String> {
        if let Some(date) = &query.date {
            return if inner.journal_dates.contains(date) {
                vec![date.clone()]
            } else {
                Vec::new()
            };
        }
        inner
            .journal_dates
            .iter()
            .filter(|date| {
                query
                    .date_from
                    .as_deref()
                    .is_none_or(|from| date.as_str() >= from)
                    && query
                        .date_to
                        .as_deref()
                        .is_none_or(|to| date.as_str() <= to)
            })
            .cloned()
            .collect()
    }

    /// Search journal summaries by date/thread/turn/keyword.
    ///
    /// Only date shards selected by the query range are loaded lazily; an
    /// unbounded query scans one day file at a time with the bounded cache.
    pub fn search_journal(
        &self,
        caller: &Bot,
        query: &JournalQuery,
    ) -> MemoryResult<Vec<JournalHit>> {
        let limit = query.validate()?;
        let mut inner = self.authorize(caller)?;
        let dates = Self::selected_journal_dates(&inner, query);
        let mut hits = Vec::new();
        for date in dates {
            if !inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )? {
                continue;
            }
            let records = inner
                .journal_cache
                .get(&date)
                .map(|day| day.records.clone())
                .unwrap_or_default();
            for located in records {
                if !query.matches(&located.record) {
                    continue;
                }
                let record = &located.record;
                hits.push(JournalHit {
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
                });
                if hits.len() >= limit {
                    return Ok(hits);
                }
            }
        }
        Ok(hits)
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
        let mut inner = self.authorize(caller)?;
        let dates = Self::selected_journal_dates(&inner, query);
        let mut views = Vec::new();
        for date in dates {
            if !inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )? {
                continue;
            }
            let records = inner
                .journal_cache
                .get(&date)
                .map(|day| day.records.clone())
                .unwrap_or_default();
            for located in records {
                if !query.matches(&located.record) {
                    continue;
                }
                if line.is_some_and(|target| located.line != target) {
                    continue;
                }
                views.push(JournalRecordView {
                    logical_path: MemoryPath::Journal {
                        date: located.record.date.clone(),
                    }
                    .to_logical_string(),
                    record: located.record,
                    line: located.line,
                });
                if views.len() >= limit {
                    return Ok(views);
                }
            }
        }
        Ok(views)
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

/// Automatic staged rewrite rules (INV-MEM-8 and provenance preservation).
///
/// Builds an old -> new EntryId map across ALL staged files so cross-file
/// moves/splits are checked uniformly:
/// - automatic flows cannot add protected markers on new entries or existing
///   non-protected entries;
/// - protected entries may only survive unchanged (exact entry equality),
///   including unchanged cross-file migration for P3 splitting;
/// - non-protected entries may move/update only when existing src/confirmed
///   references are preserved.
fn enforce_staged_rules(
    inner: &StoreInner,
    actor: MemoryOrigin,
    staged: &[(MemoryPath, Vec<ParsedEntry>)],
) -> MemoryResult<()> {
    let staged_paths: BTreeSet<MemoryPath> = staged.iter().map(|(path, _)| path.clone()).collect();
    let mut old_entries: BTreeMap<EntryId, &LocatedEntry> = BTreeMap::new();
    for located in &inner.entries {
        old_entries.insert(located.entry.id, located);
    }
    let mut seen_ids: BTreeMap<EntryId, MemoryPath> = BTreeMap::new();
    for located in &inner.entries {
        if !staged_paths.contains(&located.path) {
            seen_ids.insert(located.entry.id, located.path.clone());
        }
    }
    let mut new_entries: BTreeMap<EntryId, (&MemoryEntry, &MemoryPath)> = BTreeMap::new();
    for (path, entries) in staged {
        for parsed in entries {
            let entry = &parsed.entry;
            if seen_ids.insert(entry.id, path.clone()).is_some() {
                return Err(MemoryError::DuplicateEntryId(
                    entry.id.to_canonical_string(),
                ));
            }
            new_entries.insert(entry.id, (entry, path));
        }
    }
    if actor == MemoryOrigin::User {
        return Ok(());
    }
    // Automatic flows must not create protected entries anywhere in staged
    // files (origin=user / pinned / user markers).
    for (id, (entry, _)) in &new_entries {
        if !old_entries.contains_key(id) && entry.is_protected() {
            return Err(MemoryError::ProtectedEntry(format!(
                "automatic flow cannot add protected entry {}",
                id.to_canonical_string()
            )));
        }
    }
    for (id, old) in &old_entries {
        if !staged_paths.contains(&old.path) {
            continue;
        }
        let Some((replacement, _new_path)) = new_entries.get(id) else {
            if old.entry.is_protected() {
                return Err(MemoryError::ProtectedEntry(id.to_canonical_string()));
            }
            continue;
        };
        if old.entry.is_protected() {
            // Protected entries must remain byte-for-byte semantically
            // unchanged; moving to another shard file is allowed for P3.
            if *replacement != &old.entry {
                return Err(MemoryError::ProtectedEntry(id.to_canonical_string()));
            }
            continue;
        }
        if replacement.is_protected() {
            return Err(MemoryError::ProtectedEntry(
                "automatic flow cannot add user/pinned markers".to_owned(),
            ));
        }
        validate_provenance_preserved(&old.entry, replacement)?;
    }
    Ok(())
}

fn parse_located_entries(
    path: &MemoryPath,
    text: &str,
    config: &MemoryConfig,
) -> MemoryResult<Vec<LocatedEntry>> {
    let parsed = parse_entries_file(path, text, config);
    if let Some(diagnostic) = parsed
        .diagnostics
        .iter()
        .find(|diagnostic| diagnostic.is_malformed_entry())
    {
        return Err(MemoryError::InvalidEntry(format!(
            "serialized entry file {} is malformed at line {}: {}",
            path.to_logical_string(),
            diagnostic.line,
            diagnostic.message
        )));
    }
    Ok(parsed
        .entries
        .into_iter()
        .map(|parsed_entry| LocatedEntry {
            entry: parsed_entry.entry,
            path: path.clone(),
            line_start: parsed_entry.line_start,
            line_end: parsed_entry.line_end,
        })
        .collect())
}

fn old_diagnostics_lost(
    old_text: &str,
    old_parsed: &crate::memory::entry::ParsedEntryFile,
    new_text: &str,
) -> bool {
    if old_parsed.diagnostics.is_empty() {
        return false;
    }
    let old_lines: Vec<&str> = old_text.split('\n').collect();
    let new_lines: BTreeSet<&str> = new_text.split('\n').collect();
    old_parsed.diagnostics.iter().any(|diagnostic| {
        let Some(line) = diagnostic
            .line
            .checked_sub(1)
            .and_then(|index| old_lines.get(index))
        else {
            return true;
        };
        !new_lines.contains(*line)
    })
}

/// Replace one or more entry files and (when changed) `state.json` as a single
/// staged atomic batch. On any validation/staging/rename failure, old files
/// are preserved and in-memory entries/state are not changed (no partial
/// success, no ID reuse after failed state write). Lossy old entry files are
/// backed up only when old diagnostic/non-entry content is actually lost by
/// the new content; identical existing backups are reused.
fn apply_entry_batch(
    root: &Path,
    inner: &mut StoreInner,
    config: &MemoryConfig,
    entry_files: Vec<(MemoryPath, String)>,
    new_state: MemoryState,
) -> MemoryResult<()> {
    let mut parsed_located: Vec<(MemoryPath, Vec<LocatedEntry>)> = Vec::new();
    for (path, text) in &entry_files {
        let located = parse_located_entries(path, text, config)?;
        parsed_located.push((path.clone(), located));
    }
    for (path, new_text) in &entry_files {
        let relative = relative_path(path);
        match read_optional_text(root, &relative) {
            Ok(Some(old_text)) => {
                let old_parsed = parse_entries_file(path, &old_text, config);
                if old_diagnostics_lost(&old_text, &old_parsed, new_text) {
                    match backup_relative(root, &relative)? {
                        BackupOutcome::Created => inner.diagnostics_push(MemoryDiagnostic::new(
                            "entry_backup_created",
                            Some(path.to_logical_string()),
                            None,
                            "existing file diagnostic/prose content backed up before rewrite"
                                .to_owned(),
                        )),
                        BackupOutcome::Reused => inner.diagnostics_push(MemoryDiagnostic::new(
                            "entry_backup_reused",
                            Some(path.to_logical_string()),
                            None,
                            "identical existing backup reused for lossy rewrite".to_owned(),
                        )),
                        BackupOutcome::NotNeeded => {}
                    }
                }
            }
            Ok(None) => {}
            Err(error) if is_content_error(&error) => match backup_relative(root, &relative)? {
                BackupOutcome::Created | BackupOutcome::Reused => {
                    inner.diagnostics_push(MemoryDiagnostic::new(
                        "entry_backup_created",
                        Some(path.to_logical_string()),
                        None,
                        "existing corrupt entry file backed up before rewrite".to_owned(),
                    ))
                }
                BackupOutcome::NotNeeded => return Err(error),
            },
            Err(error) => return Err(error),
        }
    }
    let state_text = new_state.to_json()?;
    let state_relative = Path::new(STATE_RELATIVE);
    let state_unchanged = matches!(
        read_optional_text(root, state_relative),
        Ok(Some(existing)) if existing == state_text
    );
    let mut relative_files: Vec<(PathBuf, Vec<u8>)> = entry_files
        .iter()
        .map(|(path, text)| (relative_path(path), text.clone().into_bytes()))
        .collect();
    if !state_unchanged {
        relative_files.push((PathBuf::from(STATE_RELATIVE), state_text.into_bytes()));
    }
    inner.apply_staged(root, &relative_files)?;
    for (path, located) in parsed_located {
        inner.entries.retain(|existing| existing.path != path);
        inner.entries.extend(located);
    }
    inner.entries.sort_by_key(|located| located.entry.id);
    for (path, _) in &entry_files {
        let logical_path = path.to_logical_string();
        inner.diagnostics.retain(|diagnostic| {
            !(diagnostic.logical_path.as_deref() == Some(logical_path.as_str())
                && matches!(diagnostic.kind, "entry_parse" | "entry_unexpected_line"))
        });
    }
    inner.state = new_state;
    let _ = persist_entry_index_best_effort(root, inner);
    Ok(())
}

fn load_state(root: &Path, inner: &mut StoreInner) -> Option<String> {
    let relative = Path::new(STATE_RELATIVE);
    match read_optional_text(root, relative) {
        Ok(None) => None,
        Ok(Some(text)) => match MemoryState::parse(&text) {
            Ok(state) => {
                inner.state = state;
                Some(text)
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
                None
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
            None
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
        let kind = if diagnostic.is_malformed_entry() {
            "entry_parse"
        } else {
            "entry_unexpected_line"
        };
        inner.diagnostics_push(MemoryDiagnostic::new(
            kind,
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

/// Discover journal date shards by directory listing only; no journal file
/// content is read on store open (S5 lazy journal loading).
fn discover_journal_files(root: &Path, inner: &mut StoreInner) {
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
    let files: Vec<String> = match std::fs::read_dir(&dir_path) {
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
    for file_name in files {
        let Some(date) = file_name.strip_suffix(".jsonl") else {
            continue;
        };
        if is_valid_date(date) {
            inner.journal_dates.insert(date.to_owned());
        }
    }
}

struct LoadedJournalDay {
    records: Vec<LocatedJournal>,
    diagnostics: Vec<MemoryDiagnostic>,
    raw_line_count: usize,
    trailing_partial: bool,
    exists: bool,
}

/// Stream and parse one journal day file line by line without whole-file
/// loading and without applying the entry-file 8 MiB limit. Too-large journal
/// files are diagnosed but still read best-effort and never quarantined as
/// corrupt; only invalid UTF-8/binary content is quarantined by the caller.
fn load_journal_day_from_disk(
    root: &Path,
    date: &str,
    config: &MemoryConfig,
    owner_bot_id: &str,
) -> MemoryResult<LoadedJournalDay> {
    let logical_path = format!("journal/{date}.jsonl");
    let relative = PathBuf::from("journal").join(format!("{date}.jsonl"));
    let path = resolve_secure(root, &relative, false)?;
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LoadedJournalDay {
                records: Vec::new(),
                diagnostics: Vec::new(),
                raw_line_count: 0,
                trailing_partial: false,
                exists: false,
            });
        }
        Err(error) => return Err(MemoryError::io("inspect", &error)),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(MemoryError::InvalidPath(
            "journal path must be a regular file".to_owned(),
        ));
    }
    let mut diagnostics = Vec::new();
    if metadata.len() > MAX_FILE_BYTES as u64 {
        diagnostics.push(MemoryDiagnostic::new(
            "journal_file_too_large",
            Some(logical_path.clone()),
            None,
            "journal file exceeds 8 MiB; reading lines best-effort without quarantine".to_owned(),
        ));
    }
    let file = File::open(&path).map_err(|error| MemoryError::io("open", &error))?;
    let mut reader = BufReader::new(file);
    let mut line_bytes: Vec<u8> = Vec::new();
    let mut raw_line_count = 0_usize;
    let mut trailing_partial = false;
    let mut records: Vec<LocatedJournal> = Vec::new();
    let mut seen_turn_keys: BTreeSet<(String, String)> = BTreeSet::new();
    let mut seen_ids: BTreeSet<String> = BTreeSet::new();
    loop {
        line_bytes.clear();
        let read = reader
            .read_until(b'\n', &mut line_bytes)
            .map_err(|error| MemoryError::io("read", &error))?;
        if read == 0 {
            break;
        }
        raw_line_count += 1;
        let line_number = raw_line_count;
        let had_newline = line_bytes.last() == Some(&b'\n');
        if had_newline {
            line_bytes.pop();
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
        } else {
            trailing_partial = true;
        }
        let line = match std::str::from_utf8(&line_bytes) {
            Ok(line) => line,
            Err(_) => return Err(MemoryError::InvalidUtf8),
        };
        if line.is_empty() {
            continue;
        }
        if !had_newline {
            diagnostics.push(MemoryDiagnostic::new(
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
                diagnostics.push(MemoryDiagnostic::new(
                    "journal_bad_line",
                    Some(logical_path.clone()),
                    Some(line_number),
                    error,
                ));
                continue;
            }
        };
        if record.date != date {
            diagnostics.push(MemoryDiagnostic::new(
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
            diagnostics.push(MemoryDiagnostic::new(
                "journal_bot_mismatch",
                Some(logical_path.clone()),
                Some(line_number),
                "journal record belongs to another bot".to_owned(),
            ));
            continue;
        }
        let turn_key = (record.thread_id.clone(), record.turn_id.clone());
        if !seen_turn_keys.insert(turn_key) {
            diagnostics.push(MemoryDiagnostic::new(
                "journal_duplicate",
                Some(logical_path.clone()),
                Some(line_number),
                "duplicate (thread_id, turn_id) record skipped".to_owned(),
            ));
            continue;
        }
        if !seen_ids.insert(record.id.clone()) {
            diagnostics.push(MemoryDiagnostic::new(
                "journal_duplicate",
                Some(logical_path.clone()),
                Some(line_number),
                "duplicate journal record id skipped".to_owned(),
            ));
            continue;
        }
        records.push(LocatedJournal {
            record,
            line: line_number,
        });
    }
    Ok(LoadedJournalDay {
        records,
        diagnostics,
        raw_line_count,
        trailing_partial,
        exists: true,
    })
}

fn push_diagnostic_unique(diagnostics: &mut Vec<MemoryDiagnostic>, diagnostic: MemoryDiagnostic) {
    if !diagnostics.contains(&diagnostic) {
        diagnostics.push(diagnostic);
    }
}

fn remove_journal_day_derived_files(root: &Path, date: &str) {
    for relative in [journal_index_file(date), journal_keys_file(date)] {
        let relative_pathbuf = PathBuf::from(relative);
        let Ok(path) = resolve_secure(root, &relative_pathbuf, false) else {
            continue;
        };
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            continue;
        }
        let _ = std::fs::remove_file(&path);
    }
}

fn cleanup_orphan_journal_index_files(root: &Path, valid_dates: &BTreeSet<String>) {
    for relative_dir in ["index/journal", "index/journal-keys"] {
        let Ok(Some(dir_path)) = resolve_existing_dir_secure(root, &PathBuf::from(relative_dir))
        else {
            continue;
        };
        let Ok(entries) = std::fs::read_dir(&dir_path) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(metadata) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                continue;
            }
            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(date) = file_name.strip_suffix(".jsonl") else {
                continue;
            };
            if !is_valid_date(date) || !valid_dates.contains(date) {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
}

fn journal_source_len(root: &Path, date: &str) -> Option<u64> {
    let relative = PathBuf::from("journal").join(format!("{date}.jsonl"));
    let path = resolve_secure(root, &relative, false).ok()?;
    let metadata = std::fs::symlink_metadata(&path).ok()?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return None;
    }
    Some(metadata.len())
}

fn persist_journal_day_index_best_effort(
    root: &Path,
    inner: &mut StoreInner,
    date: &str,
    records: &[LocatedJournal],
    source_lines: usize,
) {
    let Some(source_bytes) = journal_source_len(root, date) else {
        return;
    };
    let index_records: Vec<JournalIndexRecord> = records
        .iter()
        .map(|located| JournalIndexRecord::from_record(&located.record, located.line))
        .collect();
    let day_text = render_journal_day_index(date, source_bytes, source_lines, &index_records);
    let key_text = render_journal_day_keys(date, source_bytes, source_lines, &index_records);
    let mut files: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    for (relative_string, logical_index, text) in [
        (
            journal_index_file(date),
            format!("index/journal/{date}.jsonl"),
            day_text,
        ),
        (
            journal_keys_file(date),
            format!("index/journal-keys/{date}.jsonl"),
            key_text,
        ),
    ] {
        let relative = PathBuf::from(&relative_string);
        let unchanged = match read_optional_text_unbounded(root, &relative) {
            Ok(Some(existing)) => existing == text,
            _ => false,
        };
        if unchanged {
            continue;
        }
        push_diagnostic_unique(
            &mut inner.diagnostics,
            MemoryDiagnostic::new(
                "index_rebuilt",
                Some(logical_index),
                None,
                "derived journal day index missing, stale, or corrupt; rebuilt".to_owned(),
            ),
        );
        files.push((relative, text.into_bytes()));
    }
    if files.is_empty() {
        return;
    }
    if let Err(error) = inner.apply_derived_staged(root, &files) {
        push_diagnostic_unique(
            &mut inner.diagnostics,
            MemoryDiagnostic::new(
                "index_write_failed",
                Some(format!("index/journal/{date}.jsonl")),
                None,
                error.to_string(),
            ),
        );
    }
}

fn build_entry_index_records(inner: &StoreInner) -> Vec<EntryIndexRecord> {
    inner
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
        .collect()
}

fn render_entry_manifest_files(
    inner: &StoreInner,
    entry_records: &[EntryIndexRecord],
) -> MemoryResult<Vec<(PathBuf, Vec<u8>)>> {
    let entries_text = render_entry_index(entry_records);
    let manifest = IndexManifest::new(entry_records.len(), inner.journal_dates.iter().cloned());
    Ok(vec![
        (PathBuf::from(ENTRY_INDEX_FILE), entries_text.into_bytes()),
        (
            PathBuf::from(INDEX_MANIFEST_FILE),
            manifest.render().into_bytes(),
        ),
    ])
}

fn entry_index_matches_persisted(
    root: &Path,
    entry_records: &[EntryIndexRecord],
    inner: &StoreInner,
) -> bool {
    let entries_text = render_entry_index(entry_records);
    let manifest_text =
        IndexManifest::new(entry_records.len(), inner.journal_dates.iter().cloned()).render();
    let entries = read_optional_text_unbounded(root, Path::new(ENTRY_INDEX_FILE));
    let manifest = read_optional_text_unbounded(root, Path::new(INDEX_MANIFEST_FILE));
    let (Ok(Some(entries)), Ok(Some(manifest))) = (entries, manifest) else {
        return false;
    };
    entries == entries_text && manifest == manifest_text
}

fn refresh_index_on_open(root: &Path, inner: &mut StoreInner) {
    cleanup_orphan_journal_index_files(root, &inner.journal_dates);
    let entry_records = build_entry_index_records(inner);
    if entry_index_matches_persisted(root, &entry_records, inner) {
        return;
    }
    inner.diagnostics_push(MemoryDiagnostic::new(
        "index_rebuilt",
        Some("index/".to_owned()),
        None,
        "derived entry index/manifest missing, stale, or corrupt; rebuilt from memory files"
            .to_owned(),
    ));
    match render_entry_manifest_files(inner, &entry_records) {
        Ok(files) => {
            if let Err(error) = inner.apply_derived_staged(root, &files) {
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

fn persist_entry_index_best_effort(root: &Path, inner: &mut StoreInner) -> MemoryResult<()> {
    let entry_records = build_entry_index_records(inner);
    if entry_index_matches_persisted(root, &entry_records, inner) {
        return Ok(());
    }
    let files = render_entry_manifest_files(inner, &entry_records)?;
    if let Err(error) = inner.apply_derived_staged(root, &files) {
        push_diagnostic_unique(
            &mut inner.diagnostics,
            MemoryDiagnostic::new(
                "index_write_failed",
                Some("index/".to_owned()),
                None,
                error.to_string(),
            ),
        );
    }
    Ok(())
}

/// Stream and verify one derived per-day journal key index file line by line.
/// The first line must be freshness metadata whose date/source byte length
/// matches the current source journal day file; the record count/last id must
/// match the metadata. Returns false on any missing/stale/truncated/invalid
/// index so the caller rebuilds it from the journal source file.
fn scan_journal_key_file(
    root: &Path,
    date: &str,
    mut visit: impl FnMut(&JournalKeyRecord),
) -> bool {
    let Some(source_bytes) = journal_source_len(root, date) else {
        return false;
    };
    let relative = PathBuf::from(journal_keys_file(date));
    let Ok(path) = resolve_secure(root, &relative, false) else {
        return false;
    };
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(_) => return false,
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return false;
    }
    let Ok(file) = File::open(&path) else {
        return false;
    };
    let mut reader = BufReader::new(file);
    let mut line_bytes = Vec::new();
    let read_next_line =
        |reader: &mut BufReader<File>, line_bytes: &mut Vec<u8>| -> Option<String> {
            line_bytes.clear();
            loop {
                match reader.read_until(b'\n', line_bytes) {
                    Ok(0) => return None,
                    Ok(_) => {
                        if line_bytes.last() == Some(&b'\n') {
                            line_bytes.pop();
                            if line_bytes.last() == Some(&b'\r') {
                                line_bytes.pop();
                            }
                        }
                        if line_bytes.is_empty() {
                            continue;
                        }
                        return std::str::from_utf8(line_bytes).ok().map(str::to_owned);
                    }
                    Err(_) => return None,
                }
            }
        };
    let Some(header_line) = read_next_line(&mut reader, &mut line_bytes) else {
        return false;
    };
    let Ok(meta) = JournalIndexMeta::parse(&header_line) else {
        return false;
    };
    if meta.date != date
        || !is_valid_date(date)
        || meta.source_bytes != source_bytes
        || meta.source_lines < meta.record_count
        || (meta.record_count > 0 && meta.source_lines == 0)
    {
        return false;
    }
    let mut count = 0_usize;
    let mut last_id: Option<String> = None;
    while let Some(line) = read_next_line(&mut reader, &mut line_bytes) {
        let Ok(record) = JournalKeyRecord::parse(&line) else {
            return false;
        };
        if record.date != date
            || !is_valid_date(&record.date)
            || record.id.is_empty()
            || record.thread_id.is_empty()
            || record.turn_id.is_empty()
            || record.line == 0
            || record.line > meta.source_lines
        {
            return false;
        }
        count += 1;
        last_id = Some(record.id.clone());
        visit(&record);
    }
    count == meta.record_count && last_id == meta.last_record_id
}

/// Verify a per-day key index against its source journal freshness metadata;
/// when missing/stale/corrupt, stream-rebuild keys from the journal day file
/// and write back fresh day/key indexes.
fn day_journal_keys_verified(
    root: &Path,
    config: &MemoryConfig,
    owner_bot_id: &str,
    inner: &mut StoreInner,
    date: &str,
) -> MemoryResult<Vec<JournalKeyRecord>> {
    if let Some(day) = inner.journal_cache.get(date) {
        return Ok(day
            .records
            .iter()
            .map(|located| JournalKeyRecord::from_journal_record(&located.record, located.line))
            .collect());
    }
    let mut keys = Vec::new();
    if scan_journal_key_file(root, date, |record| keys.push(record.clone())) {
        return Ok(keys);
    }
    let loaded = load_journal_day_from_disk(root, date, config, owner_bot_id)?;
    if !loaded.exists {
        remove_journal_day_derived_files(root, date);
        return Ok(Vec::new());
    }
    persist_journal_day_index_best_effort(
        root,
        inner,
        date,
        &loaded.records,
        loaded.raw_line_count,
    );
    Ok(loaded
        .records
        .iter()
        .map(|located| JournalKeyRecord::from_journal_record(&located.record, located.line))
        .collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GlobalJournalConflict {
    None,
    Existing {
        date: String,
        line: usize,
        id: String,
    },
    DuplicateId {
        date: String,
    },
}

/// Global `(thread_id, turn_id)` idempotency and journal record-id uniqueness
/// check across all discovered journal dates without loading all records into
/// memory. Every relevant date's key index is freshness-verified against its
/// source journal file (or rebuilt/written back); unreadable/unverifiable dates
/// are diagnosed and conservatively reject the append instead of being skipped.
fn find_global_journal_conflict(
    root: &Path,
    config: &MemoryConfig,
    owner_bot_id: &str,
    inner: &mut StoreInner,
    thread_id: &str,
    turn_id: &str,
    id: &str,
) -> MemoryResult<GlobalJournalConflict> {
    let dates: Vec<String> = inner.journal_dates.iter().cloned().collect();
    let mut duplicate_id_date = None;
    for date in dates {
        let keys = match day_journal_keys_verified(root, config, owner_bot_id, inner, &date) {
            Ok(keys) => keys,
            Err(error) => {
                let diagnostic = MemoryDiagnostic::new(
                    "journal_key_unverified",
                    Some(format!("index/journal-keys/{date}.jsonl")),
                    None,
                    error.to_string(),
                );
                let entry = inner.journal_diagnostics.entry(date.clone()).or_default();
                if !entry.contains(&diagnostic) {
                    entry.push(diagnostic);
                }
                return Err(MemoryError::Unavailable(
                    "journal keys could not be verified across all dates; append rejected",
                ));
            }
        };
        for key in keys {
            if key.thread_id == thread_id && key.turn_id == turn_id {
                return Ok(GlobalJournalConflict::Existing {
                    date: key.date,
                    line: key.line,
                    id: key.id,
                });
            }
            if key.id == id && duplicate_id_date.is_none() {
                duplicate_id_date = Some(key.date);
            }
        }
    }
    if let Some(date) = duplicate_id_date {
        return Ok(GlobalJournalConflict::DuplicateId { date });
    }
    Ok(GlobalJournalConflict::None)
}

/// Detect records in `date` that duplicate an earlier journal date's key/id
/// (earlier date/line wins deterministically) and produce diagnostics. Earlier
/// dates use freshness-verified key indexes or stream-rebuilt/written-back ones.
fn filter_cross_date_duplicates(
    root: &Path,
    config: &MemoryConfig,
    owner_bot_id: &str,
    inner: &mut StoreInner,
    date: &str,
    records: Vec<LocatedJournal>,
) -> (Vec<LocatedJournal>, Vec<MemoryDiagnostic>) {
    if records.is_empty() {
        return (records, Vec::new());
    }
    let current_turns: BTreeSet<(String, String)> = records
        .iter()
        .map(|located| {
            (
                located.record.thread_id.clone(),
                located.record.turn_id.clone(),
            )
        })
        .collect();
    let current_ids: BTreeSet<String> = records
        .iter()
        .map(|located| located.record.id.clone())
        .collect();
    let mut duplicate_turns: BTreeSet<(String, String)> = BTreeSet::new();
    let mut duplicate_ids: BTreeSet<String> = BTreeSet::new();
    let mut diagnostics = Vec::new();
    let earlier_dates: Vec<String> = inner
        .journal_dates
        .iter()
        .filter(|candidate| candidate.as_str() < date)
        .cloned()
        .collect();
    for earlier in earlier_dates {
        match day_journal_keys_verified(root, config, owner_bot_id, inner, &earlier) {
            Ok(keys) => {
                for key in keys {
                    let turn = (key.thread_id, key.turn_id);
                    if current_turns.contains(&turn) {
                        duplicate_turns.insert(turn);
                    }
                    if current_ids.contains(&key.id) {
                        duplicate_ids.insert(key.id);
                    }
                }
            }
            Err(error) => diagnostics.push(MemoryDiagnostic::new(
                "journal_cross_date_unverified",
                Some(format!("journal/{earlier}.jsonl")),
                None,
                error.to_string(),
            )),
        }
    }
    if duplicate_turns.is_empty() && duplicate_ids.is_empty() {
        return (records, diagnostics);
    }
    let logical_path = format!("journal/{date}.jsonl");
    let mut kept = Vec::new();
    for located in records {
        let turn = (
            located.record.thread_id.clone(),
            located.record.turn_id.clone(),
        );
        if duplicate_turns.contains(&turn) || duplicate_ids.contains(&located.record.id) {
            diagnostics.push(MemoryDiagnostic::new(
                "journal_cross_date_duplicate",
                Some(logical_path.clone()),
                Some(located.line),
                "duplicate (thread_id, turn_id) or journal record id exists in an earlier journal date; record skipped".to_owned(),
            ));
        } else {
            kept.push(located);
        }
    }
    (kept, diagnostics)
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
