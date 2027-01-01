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
    MAX_FILE_BYTES, append_text_bytes, apply_staged_text_files, backup_relative,
    cleanup_stale_temp_files, file_ends_with_newline, quarantine_relative, read_optional_text,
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
    JournalIndexRecord, journal_index_file, parse_journal_day_index, render_entry_index,
    render_journal_day_index,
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

    fn touch_journal_cache(&mut self, date: &str) {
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
    ) -> MemoryResult<()> {
        if self.journal_cache.contains_key(date) {
            self.touch_journal_cache(date);
            return Ok(());
        }
        let loaded = match load_journal_day_from_disk(root, date, config, owner_bot_id) {
            Ok(day) => day,
            Err(error) => {
                let relative = relative_path(&MemoryPath::Journal {
                    date: date.to_owned(),
                });
                let mut diagnostics = Vec::new();
                if is_content_error(&error) {
                    let _ = quarantine_relative(root, &relative);
                    self.journal_dates.remove(date);
                }
                diagnostics.push(MemoryDiagnostic::new(
                    "journal_file_corrupt",
                    Some(format!("journal/{date}.jsonl")),
                    None,
                    error.to_string(),
                ));
                self.journal_diagnostics
                    .insert(date.to_owned(), diagnostics);
                self.insert_journal_cache(date, CachedJournalDay::default());
                return Ok(());
            }
        };
        if !loaded.diagnostics.is_empty() {
            self.journal_diagnostics
                .insert(date.to_owned(), loaded.diagnostics.clone());
        } else {
            self.journal_diagnostics.remove(date);
        }
        if loaded.exists {
            self.journal_dates.insert(date.to_owned());
        } else {
            self.journal_dates.remove(date);
        }
        let loaded_exists = loaded.exists;
        let records_for_index = loaded.records.clone();
        let cached = CachedJournalDay {
            records: loaded.records,
            raw_line_count: loaded.raw_line_count,
            trailing_partial: loaded.trailing_partial,
            exists: loaded.exists,
        };
        let exists = loaded_exists;
        self.insert_journal_cache(date, cached);
        if exists {
            persist_journal_day_index_best_effort(root, self, date, &records_for_index, false);
        }
        Ok(())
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
            inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )?;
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
            inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )?;
            if let Some(day) = inner.journal_cache.get(&date) {
                for located in &day.records {
                    journal.push(JournalIndexRecord::from_record(
                        &located.record,
                        located.line,
                    ));
                }
            }
        }
        let built = DerivedIndex::new(entry_records, journal);
        let mut files = render_entry_manifest_files(&inner, &built.entries)?;
        let mut by_date: BTreeMap<String, Vec<JournalIndexRecord>> = BTreeMap::new();
        for record in &built.journal {
            by_date
                .entry(record.date.clone())
                .or_default()
                .push(record.clone());
        }
        for (date, records) in by_date {
            files.push((
                PathBuf::from(journal_index_file(&date)),
                render_journal_day_index(&records).into_bytes(),
            ));
        }
        inner.apply_staged(&self.root, &files)?;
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
        inner.ensure_journal_day(&self.root, &self.config, self.owner_bot_id.as_str(), &date)?;
        if let Some(existing) = inner
            .journal_cache
            .get(&date)
            .and_then(|day| {
                day.records.iter().find(|located| {
                    located.record.thread_id == record.thread_id
                        && located.record.turn_id == record.turn_id
                })
            })
            .cloned()
        {
            return Ok(JournalAppend::Existing {
                date: existing.record.date,
                line: existing.line,
                id: existing.record.id,
            });
        }
        if inner.journal_cache.get(&date).is_some_and(|day| {
            day.records
                .iter()
                .any(|located| located.record.id == record.id)
        }) {
            return Err(MemoryError::InvalidJournal(
                "duplicate journal record id".to_owned(),
            ));
        }
        let path = MemoryPath::Journal { date: date.clone() };
        let logical_path = path.to_logical_string();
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
        let previous_trailing_partial = inner
            .journal_cache
            .get(&date)
            .is_some_and(|day| day.trailing_partial);
        let new_line_number = previous_raw_lines + 1;
        append_text_bytes(&self.root, &relative, &bytes)?;
        let new_located = LocatedJournal {
            record: record.clone(),
            line: new_line_number,
        };
        if previous_trailing_partial {
            inner
                .journal_diagnostics
                .entry(date.clone())
                .or_default()
                .push(MemoryDiagnostic::new(
                    "journal_bad_line",
                    Some(logical_path.clone()),
                    Some(previous_raw_lines),
                    "previous truncated trailing line terminated by append".to_owned(),
                ));
        }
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
        persist_journal_day_index_best_effort(&self.root, &mut inner, &date, &day_records, true);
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
            inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )?;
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
            inner.ensure_journal_day(
                &self.root,
                &self.config,
                self.owner_bot_id.as_str(),
                &date,
            )?;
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

/// Back up an existing entry file before a rewrite if parsing it yields any
/// diagnostic (malformed entry or unexpected non-entry prose/index text), so
/// non-entry content is never silently erased by canonical serialization.
fn backup_lossy_entry_file(
    root: &Path,
    path: &MemoryPath,
    config: &MemoryConfig,
) -> MemoryResult<bool> {
    let relative = relative_path(path);
    match read_optional_text(root, &relative) {
        Ok(Some(text)) => {
            let parsed = parse_entries_file(path, &text, config);
            if parsed.diagnostics.is_empty() {
                Ok(false)
            } else {
                backup_relative(root, &relative)
            }
        }
        Ok(None) => Ok(false),
        Err(error) => {
            if is_content_error(&error) {
                if backup_relative(root, &relative)? {
                    Ok(true)
                } else {
                    Err(error)
                }
            } else {
                Err(error)
            }
        }
    }
}

/// Replace one or more entry files and `state.json` as a single staged atomic
/// batch. On any validation/staging/rename failure, old files are preserved
/// and in-memory entries/state are not changed (no partial success, no ID
/// reuse after failed state write).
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
    for (path, _) in &entry_files {
        if backup_lossy_entry_file(root, path, config)? {
            inner.diagnostics_push(MemoryDiagnostic::new(
                "entry_backup_created",
                Some(path.to_logical_string()),
                None,
                "existing file with diagnostics/prose backed up before rewrite".to_owned(),
            ));
        }
    }
    let state_text = new_state.to_json()?;
    let mut relative_files: Vec<(PathBuf, Vec<u8>)> = entry_files
        .iter()
        .map(|(path, text)| (relative_path(path), text.clone().into_bytes()))
        .collect();
    relative_files.push((PathBuf::from(STATE_RELATIVE), state_text.into_bytes()));
    inner.apply_staged(root, &relative_files)?;
    for (path, located) in parsed_located {
        inner.entries.retain(|existing| existing.path != path);
        inner.entries.extend(located);
    }
    inner.entries.sort_by_key(|located| located.entry.id);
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

fn persist_journal_day_index_best_effort(
    root: &Path,
    inner: &mut StoreInner,
    date: &str,
    records: &[LocatedJournal],
    _check_existing: bool,
) {
    let index_records: Vec<JournalIndexRecord> = records
        .iter()
        .map(|located| JournalIndexRecord::from_record(&located.record, located.line))
        .collect();
    let text = render_journal_day_index(&index_records);
    let relative = PathBuf::from(journal_index_file(date));
    let unchanged = match read_optional_text(root, &relative) {
        Ok(Some(existing)) => {
            existing == text
                || parse_journal_day_index(&existing)
                    .map(|parsed| parsed == index_records)
                    .unwrap_or(false)
        }
        _ => false,
    };
    if unchanged {
        return;
    }
    let logical_index = format!("index/journal/{date}.jsonl");
    inner.diagnostics_push(MemoryDiagnostic::new(
        "index_rebuilt",
        Some(logical_index.clone()),
        None,
        "derived journal day index missing, stale, or corrupt; rebuilt".to_owned(),
    ));
    if let Err(error) = inner.apply_staged(root, &[(relative, text.into_bytes())]) {
        inner.diagnostics_push(MemoryDiagnostic::new(
            "index_write_failed",
            Some(logical_index),
            None,
            error.to_string(),
        ));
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
    let entries = read_optional_text(root, Path::new(ENTRY_INDEX_FILE));
    let manifest = read_optional_text(root, Path::new(INDEX_MANIFEST_FILE));
    let (Ok(Some(entries)), Ok(Some(manifest))) = (entries, manifest) else {
        return false;
    };
    entries == entries_text && manifest == manifest_text
}

fn refresh_index_on_open(root: &Path, inner: &mut StoreInner) {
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

fn persist_entry_index_best_effort(root: &Path, inner: &mut StoreInner) -> MemoryResult<()> {
    let entry_records = build_entry_index_records(inner);
    if entry_index_matches_persisted(root, &entry_records, inner) {
        return Ok(());
    }
    let files = render_entry_manifest_files(inner, &entry_records)?;
    if let Err(error) = inner.apply_staged(root, &files) {
        inner.diagnostics_push(MemoryDiagnostic::new(
            "index_write_failed",
            Some("index/".to_owned()),
            None,
            error.to_string(),
        ));
    }
    Ok(())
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
