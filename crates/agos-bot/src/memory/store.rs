//! `BotStore` single-writer commits, redo-tx recovery, snapshots, and file locks.
//!
//! Spec: docs/architecture/memory-store.md

use crate::memory::batch::{
    Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryModel, MemoryOp,
    PlanError, PlannedBatch, mechanical_shard_ops, plan_batch,
};
use crate::memory::changes::{self, CHANGES_FILE, ChangeActor, ChangeRecord, LoadedHistory};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;

use crate::memory::journal::{self, JournalError, JournalLine, journal_rel_path};
use crate::memory::model::{
    Entry, EntryId, EntryKind, Page, PagePath, archive_page_for, scan_entry_ids,
};
use crate::memory::state::{MEMORY_SCHEMA_VERSION, State, StateError};
use agos_domain::BotId;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

/// File name of the persistent state document.
pub const STATE_FILE: &str = "state.json";
/// File name of the isolated corrupt state document.
pub const STATE_CORRUPT_FILE: &str = "state.corrupt";
/// Directory name of the redo transaction area.
pub const TX_DIR: &str = ".tx";
/// File name of the transaction record.
pub const TX_FILE: &str = ".tx/tx.json";
/// File name of the per-bot lock.
pub const LOCK_FILE: &str = ".lock";

/// Store error surface (never includes real filesystem paths).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// Another process holds the per-bot memory lock.
    Locked,
    /// Filesystem error mapped to a generic message.
    Io(String),
    /// A required root page is missing (fail-closed).
    MissingPage(String),
    /// Store structure is corrupt (fail-closed).
    CorruptStore(String),
    /// `state.json` schema version is unsupported.
    SchemaVersionMismatch {
        /// Supported version.
        expected: u32,
        /// Found version.
        found: u32,
    },
    /// Store opened in fail-closed read-only diagnostic mode.
    ReadOnly(String),
    /// Pure batch planning rejected the batch.
    Plan(PlanError),
    /// A file changed on disk relative to the cached baseline.
    ExternalModification(String),
    /// A journal file has an incomplete trailing line.
    TornJournal(String),
    /// The change-history file has an incomplete trailing line.
    TornChanges(String),
    /// The same root turn identity already exists in journal.
    DuplicateJournal(String),
    /// State parse or validation error.
    State(StateError),
    /// Journal parse or scan error.
    Journal(JournalError),
    /// Deterministic crash injection point fired (store must be reopened).
    InjectedCrash(FaultPoint),
    /// The store instance is unusable after an injected crash; reopen the store.
    Poisoned,
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Locked => f.write_str("memory store is already locked"),
            Self::Io(message) => write!(f, "memory store I/O error: {message}"),
            Self::MissingPage(page) => write!(f, "required memory page is missing: {page}"),
            Self::CorruptStore(message) => write!(f, "corrupt memory store: {message}"),
            Self::SchemaVersionMismatch { expected, found } => write!(
                f,
                "memory schema_version mismatch: expected {expected}, found {found}; create a new memory store"
            ),
            Self::ReadOnly(message) => write!(f, "memory store is read-only: {message}"),
            Self::Plan(error) => write!(f, "{error}"),
            Self::ExternalModification(path) => {
                write!(f, "external modification detected for {path}")
            }
            Self::TornJournal(path) => write!(f, "torn journal trailing line: {path}"),
            Self::TornChanges(path) => write!(f, "torn change-history trailing line: {path}"),
            Self::DuplicateJournal(id) => write!(f, "duplicate journal root turn {id}"),
            Self::State(error) => write!(f, "{error}"),
            Self::Journal(error) => write!(f, "{error}"),
            Self::InjectedCrash(point) => write!(f, "injected crash at {point:?}"),
            Self::Poisoned => f.write_str("memory store is poisoned; reopen required"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<memio::FsError> for StoreError {
    fn from(error: memio::FsError) -> Self {
        Self::Io(error.to_string())
    }
}

impl From<JournalError> for StoreError {
    fn from(error: JournalError) -> Self {
        Self::Journal(error)
    }
}

/// Deterministic crash injection points for the commit protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    /// After all `.new` files are written and fsynced, before tx is written.
    AfterNewFiles,
    /// After `.tx/tx.json` is atomically written, before any rename.
    AfterTxWritten,
    /// After the Nth (1-based) target rename.
    AfterRename(usize),
    /// During journal append: only half of the journal line bytes are written.
    DuringJournalHalfLine,
    /// During change-history append: only half of the change line bytes are written.
    DuringChangeHalfLine,
    /// After the full journal line is appended and fsynced, before deleting tx.
    BeforeDeleteTx,
    /// After tx deletion and cleanup completed (disk is fully committed).
    AfterDeleteTx,
}

/// Immutable read-side snapshot of one bot's active memory pages.
#[derive(Debug)]
pub struct MemoryView {
    bot_id: BotId,
    available: bool,
    writable: bool,
    revision: u64,
    change_records: Arc<Vec<ChangeRecord>>,
    history_continuous: bool,
    digest_matches: bool,
    pages: BTreeMap<PagePath, Arc<Page>>,
    archive_pages: BTreeSet<PagePath>,
    diagnostics: Vec<String>,
    memory_root: Option<PathBuf>,
}

impl MemoryView {
    /// Construct an unavailable view (render/tools degrade without blocking).
    pub fn unavailable(bot_id: BotId) -> Self {
        Self {
            bot_id,
            available: false,
            writable: false,
            revision: 0,
            change_records: Arc::new(Vec::new()),
            history_continuous: false,
            digest_matches: false,
            pages: BTreeMap::new(),
            archive_pages: BTreeSet::new(),
            diagnostics: vec!["store_unavailable".to_owned()],
            memory_root: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        bot_id: BotId,
        revision: u64,
        change_records: Vec<ChangeRecord>,
        history_continuous: bool,
        digest_matches: bool,
        writable: bool,
        pages: BTreeMap<PagePath, Arc<Page>>,
        archive_pages: BTreeSet<PagePath>,
        diagnostics: Vec<String>,
        memory_root: Option<PathBuf>,
    ) -> Self {
        Self {
            bot_id,
            available: true,
            writable,
            revision,
            change_records: Arc::new(change_records),
            history_continuous,
            digest_matches,
            pages,
            archive_pages,
            diagnostics,
            memory_root,
        }
    }

    /// Owning bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.bot_id
    }

    /// Whether the snapshot is backed by a usable store.
    pub fn is_available(&self) -> bool {
        self.available
    }

    /// Whether the snapshot comes from a writable store (not fail-closed read-only).
    pub fn is_writable(&self) -> bool {
        self.available && self.writable
    }

    /// Current Bot memory revision represented by this snapshot.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Loaded logical change records (contiguous valid prefix when continuous).
    pub fn change_records(&self) -> &[ChangeRecord] {
        &self.change_records
    }

    /// Whether change history parsed contiguously; intervals crossing gaps still invalidate.
    pub fn history_continuous(&self) -> bool {
        self.history_continuous
    }

    /// Whether the latest change record digest matches current logical content.
    pub fn history_digest_matches(&self) -> bool {
        self.digest_matches
    }

    /// Build a `MemoryChangeBlock` for `(from_revision, to_revision]`.
    pub fn memory_change_block(
        &self,
        config: &MemoryConfig,
        from_revision: u64,
        to_revision: u64,
    ) -> Option<agos_domain::MemoryChangeBlock> {
        if !self.available || !self.writable {
            return None;
        }
        changes::build_memory_change_block(
            &self.change_records,
            self.history_continuous,
            self.digest_matches,
            self.revision,
            config,
            from_revision,
            to_revision,
        )
    }

    /// Active pages in deterministic path order (includes degraded pages).
    pub fn pages(&self) -> &BTreeMap<PagePath, Arc<Page>> {
        &self.pages
    }

    /// Look up one active page by logical path.
    pub fn page(&self, path: &PagePath) -> Option<&Arc<Page>> {
        self.pages.get(path)
    }

    /// Logical paths of archive pages discovered without loading their contents.
    pub fn archive_pages(&self) -> &BTreeSet<PagePath> {
        &self.archive_pages
    }

    /// Store diagnostics recorded at open/recovery.
    pub fn diagnostics(&self) -> &[String] {
        &self.diagnostics
    }

    /// Logical root path for lazy journal reference rendering.
    pub(crate) fn memory_root(&self) -> Option<&std::path::Path> {
        self.memory_root.as_deref()
    }

    /// Find one entry by ID across healthy active pages.
    pub fn entry(&self, id: EntryId) -> Option<(&Page, &Entry)> {
        for page in self.pages.values() {
            if page.degraded {
                continue;
            }
            if let Some(entry) = page.entries.iter().find(|entry| entry.id == id) {
                return Some((page, entry));
            }
        }
        None
    }

    /// Iterate healthy active pages and their entries.
    pub fn healthy_pages(&self) -> impl Iterator<Item = &Arc<Page>> {
        self.pages.values().filter(|page| !page.degraded)
    }
}

/// Shared snapshot handle for read-side tools/render.
///
/// Active snapshots are swapped atomically after every commit; cold archive
/// pages are read lazily on demand.
#[derive(Clone)]
pub struct MemoryViewHandle {
    inner: Arc<RwLock<Arc<MemoryView>>>,
    memory_root: PathBuf,
}

impl std::fmt::Debug for MemoryViewHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryViewHandle").finish_non_exhaustive()
    }
}

impl MemoryViewHandle {
    fn new(memory_root: PathBuf, view: Arc<MemoryView>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(view)),
            memory_root,
        }
    }

    fn replace(&self, view: Arc<MemoryView>) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = view;
    }

    /// Take the latest immutable snapshot in O(1).
    pub fn snapshot(&self) -> Arc<MemoryView> {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Read one cold/archive page from disk without mutating store state.
    pub fn read_cold_page(&self, path: &PagePath) -> Result<Option<Page>, StoreError> {
        let Some(text) = memio::read_text(&self.memory_root, path.as_str())? else {
            return Ok(None);
        };
        Ok(Some(Page::parse(path.clone(), &text)))
    }

    pub(crate) fn memory_root(&self) -> &Path {
        &self.memory_root
    }
}

/// Successful commit summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitReport {
    /// Plan warnings (degraded redirects/skips, frozen skips).
    pub warnings: Vec<String>,
    /// Logical active pages written by this batch.
    pub written_pages: Vec<PagePath>,
    /// Whether a journal line was appended.
    pub journal_appended: bool,
    /// Whether a change-history line was appended (revision advanced).
    pub change_appended: bool,
    /// Bot memory revision after this commit.
    pub revision: u64,
}

/// Single-writer per-bot memory store holding the exclusive file lock.
pub struct BotStore {
    memory_root: PathBuf,
    bot_id: BotId,
    resolver: Arc<dyn EvidenceResolver>,
    _lock: memio::FileLock,
    state: State,
    pages: BTreeMap<PagePath, Arc<Page>>,
    archive_pages: BTreeSet<PagePath>,
    baseline: BTreeMap<String, Option<String>>,
    read_only: bool,
    diagnostics: Vec<String>,
    poisoned: bool,
    fault: Option<FaultPoint>,
    view_handle: MemoryViewHandle,
    journal_index: Option<BTreeMap<String, String>>,
    change_records: Vec<ChangeRecord>,
    history_continuous: bool,
    history_digest_matches: bool,
    config: MemoryConfig,
}

impl std::fmt::Debug for BotStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BotStore")
            .field("bot_id", &self.bot_id)
            .field("read_only", &self.read_only)
            .finish_non_exhaustive()
    }
}

impl BotStore {
    /// Open (or initialize) `<home>/bots/<bot_id>/memory/`.
    pub fn open(
        home: &Path,
        bot_id: &BotId,
        resolver: Arc<dyn EvidenceResolver>,
    ) -> Result<Self, StoreError> {
        Self::open_with_config(home, bot_id, resolver, MemoryConfig::default())
    }

    /// Open a store with explicit sharding thresholds and config.
    pub fn open_with_config(
        home: &Path,
        bot_id: &BotId,
        resolver: Arc<dyn EvidenceResolver>,
        config: MemoryConfig,
    ) -> Result<Self, StoreError> {
        let memory_root = memory_root_for(home, bot_id);
        Self::open_at_with_config(memory_root, bot_id.clone(), resolver, config)
    }

    /// Open a store at an explicit memory root (host/tests keep paths internal).
    pub fn open_at(
        memory_root: PathBuf,
        bot_id: BotId,
        resolver: Arc<dyn EvidenceResolver>,
    ) -> Result<Self, StoreError> {
        Self::open_at_with_config(memory_root, bot_id, resolver, MemoryConfig::default())
    }

    fn open_at_with_config(
        memory_root: PathBuf,
        bot_id: BotId,
        resolver: Arc<dyn EvidenceResolver>,
        config: MemoryConfig,
    ) -> Result<Self, StoreError> {
        memio::ensure_root(&memory_root)?;
        memio::ensure_dir(&memory_root, TX_DIR)?;
        memio::ensure_dir(&memory_root, journal::JOURNAL_DIR)?;
        let lock =
            memio::try_acquire_lock(&memory_root, LOCK_FILE).map_err(|error| match error {
                memio::FsError::Locked => StoreError::Locked,
                other => StoreError::from(other),
            })?;
        let mut diagnostics: Vec<String> = Vec::new();

        // 1. Redo-tx roll-forward before any other repair.
        let tx_present = memio::read_bytes(&memory_root, TX_FILE)?.is_some();
        if tx_present {
            match read_tx(&memory_root) {
                Ok(tx) => match recover_tx(&memory_root, &tx) {
                    Ok(()) => diagnostics.push("tx_recovered".to_owned()),
                    Err(errors) => {
                        diagnostics.extend(errors);
                        return Self::open_read_only(
                            memory_root,
                            bot_id,
                            resolver,
                            lock,
                            diagnostics,
                            config,
                        );
                    }
                },
                Err(error) => {
                    diagnostics.push(format!("tx_corrupt: {error}"));
                    return Self::open_read_only(
                        memory_root,
                        bot_id,
                        resolver,
                        lock,
                        diagnostics,
                        config,
                    );
                }
            }
        }

        // 2. Fresh store initialization or missing-page fail-closed.
        let root_pages = [
            PagePath::parse("rules.md").expect("rules path"),
            PagePath::parse("facts.md").expect("facts path"),
            PagePath::parse("knowledge.md").expect("knowledge path"),
        ];
        let any_root = root_pages
            .iter()
            .any(|path| matches!(memio::file_len(&memory_root, path.as_str()), Ok(Some(_))));
        let has_state = memio::file_len(&memory_root, STATE_FILE)?.is_some();
        let mut page_files = Vec::new();
        for kind in ["rules", "facts", "knowledge", "archive"] {
            page_files.extend(memio::list_files_recursive(&memory_root, kind)?);
        }
        let journal_dates = journal::list_journal_dates(&memory_root)?;
        let has_changes = memio::file_len(&memory_root, CHANGES_FILE)?.is_some();
        let fresh = !any_root
            && !has_state
            && page_files.is_empty()
            && journal_dates.is_empty()
            && !has_changes;
        if fresh {
            memio::write_new_file(&memory_root, "rules.md", b"# Rules\n")?;
            memio::write_new_file(&memory_root, "facts.md", b"# Facts\n")?;
            memio::write_new_file(&memory_root, "knowledge.md", b"# Knowledge\n")?;
            memio::write_new_file(&memory_root, CHANGES_FILE, b"")?;
            let initial_state = State::default();
            memio::write_new_file(
                &memory_root,
                STATE_FILE,
                initial_state.to_json_string().as_bytes(),
            )?;
            diagnostics.push("store_initialized".to_owned());
        } else if !any_root {
            return Err(StoreError::MissingPage("root pages missing".to_owned()));
        }

        // 3. Clean orphan `.new` files (crash after writing .new, before tx).
        cleanup_orphan_new_files(&memory_root, &mut diagnostics)?;

        // 4. Torn journal trailing lines without tx: truncate and diagnose.
        for date in journal::list_journal_dates(&memory_root)? {
            let rel = journal_rel_path(&date)?;
            if memio::truncate_incomplete_last_line(&memory_root, &rel)? {
                diagnostics.push(format!("journal_torn_truncated: {date}"));
            }
        }
        // Change-history trailing torn line without tx: truncate and diagnose.
        if memio::truncate_incomplete_last_line(&memory_root, CHANGES_FILE)? {
            diagnostics.push("changes_torn_truncated".to_owned());
        }
        // Existing day files get raw-byte hash baselines so runtime external
        // modifications are detected even before this instance appends to them.
        let mut journal_baselines: Vec<(String, String)> = Vec::new();
        for date in journal::list_journal_dates(&memory_root)? {
            let rel = journal_rel_path(&date)?;
            if let Some(bytes) = memio::read_bytes(&memory_root, &rel)? {
                journal_baselines.push((rel, memio::content_hash(&bytes)));
            }
        }

        // 5. Load or conservatively reset state.json.
        let mut state_reset = false;
        let existing_state_text = memio::read_text(&memory_root, STATE_FILE)?;
        let mut state = match existing_state_text {
            Some(text) => match State::from_json_str(&text) {
                Ok(state) => state,
                Err(StateError::SchemaVersionMismatch { expected, found }) => {
                    return Err(StoreError::SchemaVersionMismatch { expected, found });
                }
                Err(error) => {
                    diagnostics.push(format!("state.corrupt: {error}"));
                    quarantine_corrupt_state(&memory_root)?;
                    state_reset = true;
                    State::default()
                }
            },
            None => {
                diagnostics.push("state.missing".to_owned());
                state_reset = true;
                State::default()
            }
        };

        // 6. Load active pages and scan all page raw bytes for IDs and baselines.
        let mut pages: BTreeMap<PagePath, Arc<Page>> = BTreeMap::new();
        let mut archive_paths: BTreeSet<PagePath> = BTreeSet::new();
        let mut baseline: BTreeMap<String, Option<String>> = BTreeMap::new();
        for (rel, hash) in journal_baselines {
            baseline.insert(rel, Some(hash));
        }
        let mut scanned_max = [0_u64; 3];

        for root_path in &root_pages {
            let text = memio::read_text(&memory_root, root_path.as_str())?
                .ok_or_else(|| StoreError::MissingPage(root_path.to_string()))?;
            let bytes = text.as_bytes();
            let hash = memio::content_hash(bytes);
            baseline.insert(root_path.as_str().to_owned(), Some(hash));
            let scanned = scan_entry_ids(&text);
            merge_max(&mut scanned_max, &scanned);
            let page = Page::parse(root_path.clone(), &text);
            pages.insert(root_path.clone(), Arc::new(page));
        }
        for kind in ["rules", "facts", "knowledge"] {
            for rel in memio::list_files_recursive(&memory_root, kind)? {
                let path = PagePath::parse(&rel)
                    .map_err(|_| StoreError::CorruptStore(format!("invalid page path {rel}")))?;
                if !path.is_shard() {
                    return Err(StoreError::CorruptStore(format!(
                        "unexpected page path {rel}"
                    )));
                }
                let bytes = memio::read_bytes(&memory_root, &rel)?
                    .ok_or_else(|| StoreError::MissingPage(rel.clone()))?;
                let text = decode_page_bytes(&bytes, &rel)?;
                let hash = memio::content_hash(&bytes);
                baseline.insert(rel.clone(), Some(hash));
                let scanned = scan_entry_ids(&text);
                merge_max(&mut scanned_max, &scanned);
                let page = Page::parse(path.clone(), &text);
                pages.insert(path, Arc::new(page));
            }
        }
        for rel in memio::list_files_recursive(&memory_root, "archive")? {
            let path = PagePath::parse(&rel).map_err(|_| {
                StoreError::CorruptStore(format!("invalid archive page path {rel}"))
            })?;
            if !path.is_archive() {
                return Err(StoreError::CorruptStore(format!(
                    "unexpected archive page path {rel}"
                )));
            }
            let bytes = memio::read_bytes(&memory_root, &rel)?
                .ok_or_else(|| StoreError::MissingPage(rel.clone()))?;
            let text = decode_page_bytes(&bytes, &rel)?;
            let hash = memio::content_hash(&bytes);
            baseline.insert(rel.clone(), Some(hash));
            let scanned = scan_entry_ids(&text);
            merge_max(&mut scanned_max, &scanned);
            archive_paths.insert(path);
        }

        // 7. Global duplicate IDs across active pages degrade the involved pages.
        mark_cross_page_duplicates(&mut pages);

        // 8. Reconcile next_ids against all page raw bytes (never reuse IDs).
        let mut changed = state_reset;
        for (index, kind) in EntryKind::all().into_iter().enumerate() {
            let minimum = scanned_max[index].saturating_add(1).max(1);
            let before = state.next_ids.get(kind);
            state.next_ids.raise_to(kind, minimum);
            if state.next_ids.get(kind) != before {
                changed = true;
            }
        }
        if state_reset {
            state.pending.clear();
            state.tidy.watermark = journal::latest_journal_date(&memory_root)?;
            state.tidy.run = None;
        }

        // 9. Load and validate change history; reconcile offline hand edits or
        // conservatively advance a gap revision on corrupt/missing state/history.
        let loaded = changes::load_history(&memory_root)?;
        if let Some(error) = &loaded.error {
            diagnostics.push(format!("changes.corrupt: {error}"));
        }
        let summary_max_chars = config.change_block_summary_max_chars;
        let current_digest = changes::content_digest_with_limit(&pages, summary_max_chars);
        let recovery_date = record_date_for_root(&memory_root, &pages);
        let mut records = loaded.records.clone();
        let mut continuous = loaded.continuous && loaded.error.is_none();
        let mut history_diff_safe = true;
        if continuous && !records.is_empty() {
            match changes::history_digest_status(&records, summary_max_chars) {
                changes::HistoryDigestStatus::Valid => {}
                changes::HistoryDigestStatus::Gap => {
                    history_diff_safe = false;
                }
                changes::HistoryDigestStatus::Invalid => {
                    diagnostics.push("changes.corrupt: content_digest mismatch".to_owned());
                    continuous = false;
                    history_diff_safe = false;
                }
            }
        }
        let mut digest_matches = false;

        if state_reset {
            let last_rev = records.last().map(|record| record.revision).unwrap_or(0);
            let new_revision = if continuous {
                last_rev.saturating_add(1)
            } else {
                last_rev
                    .max(
                        loaded
                            .last_line
                            .as_ref()
                            .map(|record| record.revision)
                            .unwrap_or(0),
                    )
                    .saturating_add(1)
            };
            let record = changes::gap_record(
                new_revision,
                ChangeActor::User,
                recovery_date.clone(),
                current_digest.clone(),
                summary_max_chars,
                "memory state unavailable or corrupt",
            );
            append_change_record_at_open(&memory_root, &record)?;
            if continuous {
                records.push(record);
                history_diff_safe = false;
                digest_matches = true;
            }
            state.revision = new_revision;
            changed = true;
            diagnostics.push(format!("changes_gap: revision {new_revision}"));
        } else if !has_changes && state.revision > 0 {
            continuous = false;
        }

        if !state_reset {
            if continuous {
                let last_rev = records.last().map(|record| record.revision).unwrap_or(0);
                if last_rev > state.revision {
                    let last_digest = records.last().map(|record| record.content_digest.as_str());
                    if last_digest == Some(current_digest.as_str()) {
                        state.revision = last_rev;
                        changed = true;
                        digest_matches = true;
                        diagnostics.push(format!("state.revision_rolled_forward: {last_rev}"));
                    } else {
                        let new_revision = last_rev.saturating_add(1);
                        let record = changes::gap_record(
                            new_revision,
                            ChangeActor::User,
                            recovery_date.clone(),
                            current_digest.clone(),
                            summary_max_chars,
                            "change history digest mismatch",
                        );
                        append_change_record_at_open(&memory_root, &record)?;
                        records.push(record);
                        history_diff_safe = false;
                        state.revision = new_revision;
                        changed = true;
                        digest_matches = true;
                        diagnostics.push(format!("changes_gap: revision {new_revision}"));
                    }
                } else if last_rev < state.revision {
                    continuous = false;
                } else if records.is_empty() {
                    // Revision 0: only an offline edit that changes the logical
                    // index (for example hand-authored entries/headers) reconciles.
                    if let Some(expected) = changes::fold_logical_index(&records, summary_max_chars)
                    {
                        let current_index =
                            changes::logical_index_from_pages(&pages, summary_max_chars);
                        if current_index != expected {
                            let new_revision = 1_u64;
                            if let Some(record) = changes::reconciliation_record(
                                &expected,
                                &current_index,
                                ChangeActor::User,
                                recovery_date.clone(),
                                new_revision,
                                current_digest.clone(),
                                summary_max_chars,
                            ) {
                                append_change_record_at_open(&memory_root, &record)?;
                                records.push(record);
                                state.revision = new_revision;
                                changed = true;
                                diagnostics
                                    .push(format!("changes_reconciled: revision {new_revision}"));
                            }
                        }
                    }
                    digest_matches = true;
                } else {
                    let last_record = records.last().expect("record checked");
                    if last_record.content_digest == current_digest {
                        digest_matches = true;
                    } else {
                        let expected = changes::fold_logical_index(&records, summary_max_chars);
                        let new_revision = state.revision.saturating_add(1);
                        let record = match expected {
                            Some(expected) => {
                                let current_index =
                                    changes::logical_index_from_pages(&pages, summary_max_chars);
                                changes::reconciliation_record(
                                    &expected,
                                    &current_index,
                                    ChangeActor::User,
                                    recovery_date.clone(),
                                    new_revision,
                                    current_digest.clone(),
                                    summary_max_chars,
                                )
                                .unwrap_or_else(|| {
                                    changes::gap_record(
                                        new_revision,
                                        ChangeActor::User,
                                        recovery_date.clone(),
                                        current_digest.clone(),
                                        summary_max_chars,
                                        "offline content change has no logical index diff",
                                    )
                                })
                            }
                            None => changes::gap_record(
                                new_revision,
                                ChangeActor::User,
                                recovery_date.clone(),
                                current_digest.clone(),
                                summary_max_chars,
                                "change history not safely foldable",
                            ),
                        };
                        let is_gap = record.is_gap();
                        append_change_record_at_open(&memory_root, &record)?;
                        records.push(record);
                        state.revision = new_revision;
                        changed = true;
                        digest_matches = true;
                        if is_gap {
                            history_diff_safe = false;
                        }
                        diagnostics.push(if is_gap {
                            format!("changes_gap: revision {new_revision}")
                        } else {
                            format!("changes_reconciled: revision {new_revision}")
                        });
                    }
                }
            }
            if !continuous {
                let stabilized = loaded.last_line.as_ref().is_some_and(|record| {
                    record.is_gap()
                        && record.revision == state.revision
                        && record.content_digest == current_digest
                });
                if !stabilized {
                    let max_rev = records
                        .last()
                        .map(|record| record.revision)
                        .unwrap_or(0)
                        .max(
                            loaded
                                .last_line
                                .as_ref()
                                .map(|record| record.revision)
                                .unwrap_or(0),
                        );
                    let new_revision = state.revision.max(max_rev).saturating_add(1);
                    let record = changes::gap_record(
                        new_revision,
                        ChangeActor::User,
                        recovery_date.clone(),
                        current_digest.clone(),
                        summary_max_chars,
                        "change history missing or corrupt",
                    );
                    append_change_record_at_open(&memory_root, &record)?;
                    state.revision = new_revision;
                    changed = true;
                    diagnostics.push(format!("changes_gap: revision {new_revision}"));
                }
                digest_matches = false;
                history_diff_safe = false;
            }
        }

        if changed || !has_state {
            memio::write_replace_existing(
                &memory_root,
                STATE_FILE,
                state.to_json_string().as_bytes(),
            )?;
        }
        let state_bytes = memio::read_bytes(&memory_root, STATE_FILE)?
            .unwrap_or_else(|| state.to_json_string().into_bytes());
        baseline.insert(
            STATE_FILE.to_owned(),
            Some(memio::content_hash(&state_bytes)),
        );
        let changes_bytes = memio::read_bytes(&memory_root, CHANGES_FILE)?;
        baseline.insert(
            CHANGES_FILE.to_owned(),
            changes_bytes
                .as_ref()
                .map(|bytes| memio::content_hash(bytes)),
        );
        let _ = &loaded;

        let view = Arc::new(MemoryView::new(
            bot_id.clone(),
            state.revision,
            records.clone(),
            continuous && history_diff_safe,
            digest_matches,
            true,
            pages.clone(),
            archive_paths.clone(),
            diagnostics.clone(),
            Some(memory_root.clone()),
        ));
        let view_handle = MemoryViewHandle::new(memory_root.clone(), view);
        Ok(Self {
            memory_root,
            bot_id,
            resolver,
            _lock: lock,
            state,
            pages,
            archive_pages: archive_paths,
            baseline,
            read_only: false,
            diagnostics,
            poisoned: false,
            fault: None,
            view_handle,
            journal_index: None,
            change_records: records,
            history_continuous: continuous && history_diff_safe,
            history_digest_matches: digest_matches,
            config,
        })
    }

    fn open_read_only(
        memory_root: PathBuf,
        bot_id: BotId,
        resolver: Arc<dyn EvidenceResolver>,
        lock: memio::FileLock,
        diagnostics: Vec<String>,
        config: MemoryConfig,
    ) -> Result<Self, StoreError> {
        let existing_state = memio::read_text(&memory_root, STATE_FILE).ok().flatten();
        let state = match existing_state {
            Some(text) => match State::from_json_str(&text) {
                Ok(state) => state,
                Err(StateError::SchemaVersionMismatch { expected, found }) => {
                    return Err(StoreError::SchemaVersionMismatch { expected, found });
                }
                Err(_) => State::default(),
            },
            None => State::default(),
        };
        let loaded = changes::load_history(&memory_root).unwrap_or_else(|_| LoadedHistory {
            continuous: false,
            ..LoadedHistory::default()
        });
        let records = loaded.records.clone();
        let revision = state
            .revision
            .max(records.last().map(|record| record.revision).unwrap_or(0));
        let mut pages = BTreeMap::new();
        for root_path in ["rules.md", "facts.md", "knowledge.md"] {
            let Ok(path) = PagePath::parse(root_path) else {
                continue;
            };
            if let Ok(Some(text)) = memio::read_text(&memory_root, root_path) {
                pages.insert(path.clone(), Arc::new(Page::parse(path, &text)));
            }
        }
        let mut archive_paths = BTreeSet::new();
        if let Ok(rels) = memio::list_files_recursive(&memory_root, "archive") {
            for rel in rels {
                if let Ok(path) = PagePath::parse(&rel)
                    && path.is_archive()
                {
                    archive_paths.insert(path);
                }
            }
        }
        let view = Arc::new(MemoryView::new(
            bot_id.clone(),
            revision,
            records.clone(),
            false,
            false,
            false,
            pages.clone(),
            archive_paths.clone(),
            diagnostics.clone(),
            Some(memory_root.clone()),
        ));
        let view_handle = MemoryViewHandle::new(memory_root.clone(), view);
        Ok(Self {
            memory_root,
            bot_id,
            resolver,
            _lock: lock,
            state,
            pages,
            archive_pages: archive_paths,
            baseline: BTreeMap::new(),
            read_only: true,
            diagnostics,
            poisoned: false,
            fault: None,
            view_handle,
            journal_index: None,
            change_records: records,
            history_continuous: false,
            history_digest_matches: false,
            config,
        })
    }

    /// Owning bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.bot_id
    }

    /// Current committed state.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Latest immutable active snapshot.
    pub fn view(&self) -> Arc<MemoryView> {
        self.view_handle.snapshot()
    }

    /// Cloned snapshot handle for read-side tools and render.
    pub fn view_handle(&self) -> MemoryViewHandle {
        self.view_handle.clone()
    }

    /// Open/recovery diagnostics.
    pub fn diagnostics(&self) -> &[String] {
        &self.diagnostics
    }

    /// Whether the store opened in fail-closed read-only mode.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Arm a one-shot deterministic crash injection point.
    pub fn arm_fault(&mut self, point: FaultPoint) {
        self.fault = Some(point);
    }

    fn inject(&mut self, point: FaultPoint) -> Result<(), StoreError> {
        if self.fault == Some(point) {
            self.fault = None;
            self.poisoned = true;
            return Err(StoreError::InjectedCrash(point));
        }
        Ok(())
    }

    fn ensure_not_blocked(&self) -> Result<(), StoreError> {
        if self.read_only {
            return Err(StoreError::ReadOnly(
                self.diagnostics
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "store opened read-only".to_owned()),
            ));
        }
        if self.poisoned {
            return Err(StoreError::Poisoned);
        }
        Ok(())
    }

    fn check_baseline(&self, rel: &str) -> Result<(), StoreError> {
        let disk_hash =
            memio::read_bytes(&self.memory_root, rel)?.map(|bytes| memio::content_hash(&bytes));
        match self.baseline.get(rel) {
            Some(expected) => {
                if disk_hash != *expected {
                    return Err(StoreError::ExternalModification(rel.to_owned()));
                }
            }
            None => {
                if disk_hash.is_some() {
                    return Err(StoreError::ExternalModification(rel.to_owned()));
                }
            }
        }
        Ok(())
    }

    fn ensure_journal_index(&mut self) -> Result<(), StoreError> {
        if self.journal_index.is_some() {
            return Ok(());
        }
        let root = self.memory_root.clone();
        let mut map = BTreeMap::new();
        journal::visit_journal(&root, None, None, |line| {
            map.insert(line.root_turn_id.as_str().to_owned(), line.date.clone());
            true
        })
        .map_err(StoreError::Journal)?;
        self.journal_index = Some(map);
        Ok(())
    }

    fn load_archive_page_for_plan(
        &self,
        path: &PagePath,
        model_pages: &mut BTreeMap<PagePath, Arc<Page>>,
    ) -> Result<(), StoreError> {
        if model_pages.contains_key(path) {
            return Ok(());
        }
        self.check_baseline(path.as_str())?;
        if let Some(text) = memio::read_text(&self.memory_root, path.as_str())? {
            model_pages.insert(path.clone(), Arc::new(Page::parse(path.clone(), &text)));
        }
        Ok(())
    }

    fn load_needed_archive_pages(
        &self,
        batch: &Batch,
        model_pages: &mut BTreeMap<PagePath, Arc<Page>>,
    ) -> Result<(), StoreError> {
        if batch.ops.is_empty() {
            return Ok(());
        }
        // Automatic tidy batches only touch active pages; load archive pages
        // lazily on demand. Other actors preserve the full fail-closed archive
        // validation baseline.
        if batch.actor != BatchActor::Tidy {
            for path in &self.archive_pages {
                self.load_archive_page_for_plan(path, model_pages)?;
            }
            return Ok(());
        }
        let mut active_evidence: BTreeSet<String> = BTreeSet::new();
        for page in self.pages.values() {
            for entry in &page.entries {
                active_evidence.extend(entry.evidence.iter().cloned());
            }
        }
        let mut needed: BTreeSet<PagePath> = BTreeSet::new();
        for op in &batch.ops {
            if let MemoryOp::ArchiveEntry { id } = op
                && let Some(entry) = self
                    .pages
                    .values()
                    .find_map(|page| page.entries.iter().find(|entry| entry.id == *id))
                && let Ok(path) = archive_page_for(entry.id.kind, &entry.date)
                && self.archive_pages.contains(&path)
            {
                needed.insert(path);
            }
            let draft: Option<&EntryDraft> = match op {
                MemoryOp::AddEntry { draft, .. }
                | MemoryOp::UpdateEntry { draft, .. }
                | MemoryOp::ReplaceEntry { draft, .. }
                | MemoryOp::MergeEntries { draft, .. } => Some(draft),
                _ => None,
            };
            if let Some(draft) = draft {
                for evidence in &draft.evidence {
                    if active_evidence.contains(evidence) {
                        continue;
                    }
                    if self.resolver.resolve(&self.bot_id, evidence) == EvidenceSource::UserOrClient
                    {
                        continue;
                    }
                    // Unknown/new evidence may resolve through an archived
                    // evidence chain; load all cold archive pages to verify.
                    for path in &self.archive_pages {
                        self.load_archive_page_for_plan(path, model_pages)?;
                    }
                    return Ok(());
                }
            }
        }
        for path in needed {
            self.load_archive_page_for_plan(&path, model_pages)?;
        }
        Ok(())
    }

    /// Commit one planned batch using the redo-tx protocol.
    ///
    /// Before the final plan/commit, touched healthy active pages that exceed the
    /// hard shard thresholds are split mechanically into complete-entry child
    /// shards with an updated directory header (never dropping entries).
    pub fn commit(&mut self, batch: Batch) -> Result<CommitReport, StoreError> {
        self.ensure_not_blocked()?;
        let mut model_pages = self.pages.clone();
        // Evidence chains include archived entries, and archive targets must be
        // read before planning so archived evidence and pages stay fail-closed.
        self.load_needed_archive_pages(&batch, &mut model_pages)?;
        if batch.ops.is_empty() {
            let model = MemoryModel {
                bot_id: &self.bot_id,
                pages: &model_pages,
                state: &self.state,
                resolver: self.resolver.as_ref(),
                config: &self.config,
            };
            let planned = plan_batch(&model, &batch).map_err(StoreError::Plan)?;
            return self.commit_planned(planned);
        }
        let mut augmented = batch;
        for _ in 0..8 {
            let planned = {
                let model = MemoryModel {
                    bot_id: &self.bot_id,
                    pages: &model_pages,
                    state: &self.state,
                    resolver: self.resolver.as_ref(),
                    config: &self.config,
                };
                plan_batch(&model, &augmented).map_err(StoreError::Plan)?
            };
            let mut shard_ops = Vec::new();
            for (path, page) in &planned.pages {
                if path.is_archive() {
                    continue;
                }
                if let Some(ops) = mechanical_shard_ops(path, page, &self.config) {
                    shard_ops.extend(ops);
                }
            }
            if shard_ops.is_empty() {
                return self.commit_planned(planned);
            }
            augmented.ops.extend(shard_ops);
        }
        let model = MemoryModel {
            bot_id: &self.bot_id,
            pages: &model_pages,
            state: &self.state,
            resolver: self.resolver.as_ref(),
            config: &self.config,
        };
        let planned = plan_batch(&model, &augmented).map_err(StoreError::Plan)?;
        self.commit_planned(planned)
    }

    /// Plan a batch without writing (pure; useful for validation previews).
    pub fn preview(&self, batch: &Batch) -> Result<PlannedBatch, StoreError> {
        let mut model_pages = self.pages.clone();
        self.load_needed_archive_pages(batch, &mut model_pages)?;
        let model = MemoryModel {
            bot_id: &self.bot_id,
            pages: &model_pages,
            state: &self.state,
            resolver: self.resolver.as_ref(),
            config: &self.config,
        };
        plan_batch(&model, batch).map_err(StoreError::Plan)
    }

    fn commit_planned(&mut self, planned: PlannedBatch) -> Result<CommitReport, StoreError> {
        // Build full content set: changed pages + state.json (journal excluded).
        let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for (path, page) in &planned.pages {
            files.insert(path.as_str().to_owned(), page.render().into_bytes());
        }
        files.insert(
            STATE_FILE.to_owned(),
            planned.state.to_json_string().into_bytes(),
        );
        // Preflight external-modification checks (including change history).
        for rel in files.keys() {
            self.check_baseline(rel)?;
        }
        self.check_baseline(CHANGES_FILE)?;
        let journal_preflight = if let Some(planned_journal) = &planned.journal {
            let rel = &planned_journal.rel_path;
            let current_opt = memio::read_bytes(&self.memory_root, rel)?;
            match self.baseline.get(rel) {
                Some(Some(expected)) => {
                    let Some(bytes) = &current_opt else {
                        return Err(StoreError::ExternalModification(rel.clone()));
                    };
                    if memio::content_hash(bytes) != *expected {
                        return Err(StoreError::ExternalModification(rel.clone()));
                    }
                }
                Some(None) | None => {
                    if current_opt.is_some() {
                        return Err(StoreError::ExternalModification(rel.clone()));
                    }
                }
            }
            let current = current_opt.unwrap_or_default();
            if !current.is_empty() && current.last() != Some(&b'\n') {
                return Err(StoreError::TornJournal(rel.clone()));
            }
            self.ensure_journal_index()?;
            if let Some(index) = &self.journal_index
                && index.contains_key(planned_journal.line.root_turn_id.as_str())
            {
                return Err(StoreError::DuplicateJournal(
                    planned_journal.line.root_turn_id.to_string(),
                ));
            }
            let base_hash = memio::content_hash(&current);
            let line_bytes = planned_journal.line_bytes.len() as u64;
            let mut new_full = current.clone();
            new_full.extend_from_slice(&planned_journal.line_bytes);
            Some((rel.clone(), current, base_hash, line_bytes, new_full))
        } else {
            None
        };
        let changes_preflight = if let Some(planned_change) = &planned.changes {
            if planned_change.record.revision != self.state.revision.saturating_add(1)
                || planned_change.record.from_revision != self.state.revision
            {
                return Err(StoreError::CorruptStore(
                    "planned change revision does not follow current revision".to_owned(),
                ));
            }
            let rel = CHANGES_FILE;
            let current_opt = memio::read_bytes(&self.memory_root, rel)?;
            match self.baseline.get(rel) {
                Some(Some(expected)) => {
                    let Some(bytes) = &current_opt else {
                        return Err(StoreError::ExternalModification(rel.to_owned()));
                    };
                    if memio::content_hash(bytes) != *expected {
                        return Err(StoreError::ExternalModification(rel.to_owned()));
                    }
                }
                Some(None) | None => {
                    if current_opt.is_some() {
                        return Err(StoreError::ExternalModification(rel.to_owned()));
                    }
                }
            }
            let current = current_opt.unwrap_or_default();
            if !current.is_empty() && current.last() != Some(&b'\n') {
                return Err(StoreError::TornChanges(rel.to_owned()));
            }
            let base_hash = memio::content_hash(&current);
            let line_bytes = planned_change.line_bytes.len() as u64;
            let mut new_full = current.clone();
            new_full.extend_from_slice(&planned_change.line_bytes);
            Some((rel.to_owned(), current, base_hash, line_bytes, new_full))
        } else {
            None
        };

        let mut tx_files: BTreeMap<String, TxFile> = BTreeMap::new();
        for (rel, bytes) in &files {
            let old_hash = match self.baseline.get(rel) {
                Some(Some(hash)) => Some(hash.clone()),
                _ => None,
            };
            tx_files.insert(
                rel.clone(),
                TxFile {
                    old_hash,
                    new_hash: memio::content_hash(bytes),
                },
            );
        }
        let tx_journal =
            journal_preflight
                .as_ref()
                .map(
                    |(rel, current, base_hash, line_bytes, _new_full)| TxStream {
                        path: rel.clone(),
                        base_len: current.len() as u64,
                        base_hash: base_hash.clone(),
                        line_bytes: *line_bytes,
                    },
                );
        let tx_changes =
            changes_preflight
                .as_ref()
                .map(
                    |(rel, current, base_hash, line_bytes, _new_full)| TxStream {
                        path: rel.clone(),
                        base_len: current.len() as u64,
                        base_hash: base_hash.clone(),
                        line_bytes: *line_bytes,
                    },
                );
        let tx = TxRecord {
            schema_version: MEMORY_SCHEMA_VERSION,
            files: tx_files,
            journal: tx_journal,
            changes: tx_changes,
        };
        let _ = (&journal_preflight, &changes_preflight);

        // Step 1: write same-directory `.new` files (0600, fsync file + parent).
        for (rel, bytes) in &files {
            let new_rel = format!("{rel}.new");
            memio::write_new_file(&self.memory_root, &new_rel, bytes)?;
        }
        if let Some(planned_journal) = &planned.journal {
            let new_rel = format!("{}.new", planned_journal.rel_path);
            memio::write_new_file(&self.memory_root, &new_rel, &planned_journal.line_bytes)?;
        }
        if let Some(planned_change) = &planned.changes {
            let new_rel = format!("{CHANGES_FILE}.new");
            memio::write_new_file(&self.memory_root, &new_rel, &planned_change.line_bytes)?;
        }
        self.inject(FaultPoint::AfterNewFiles)?;

        // Step 2: atomically write `.tx/tx.json`.
        memio::write_file_atomic(&self.memory_root, TX_FILE, tx.to_json_string().as_bytes())?;
        self.inject(FaultPoint::AfterTxWritten)?;

        // Step 3: rename each target in sorted order.
        let mut renamed = 0_usize;
        for rel in tx.files.keys() {
            let new_rel = format!("{rel}.new");
            memio::rename_file(&self.memory_root, &new_rel, rel)?;
            renamed += 1;
            self.inject(FaultPoint::AfterRename(renamed))?;
        }

        // Step 4: append journal line bytes.
        let mut journal_result: Option<(String, Vec<u8>)> = None;
        if let (Some(tx_journal), Some(planned_journal)) = (&tx.journal, &planned.journal) {
            let new_rel = format!("{}.new", tx_journal.path);
            let line_bytes = memio::read_bytes(&self.memory_root, &new_rel)?
                .ok_or_else(|| StoreError::CorruptStore(format!("missing {new_rel}")))?;
            if line_bytes.len() as u64 != tx_journal.line_bytes {
                return Err(StoreError::CorruptStore(
                    "journal temporary byte count mismatch".to_owned(),
                ));
            }
            if memio::file_len(&self.memory_root, &tx_journal.path)?.is_none() {
                memio::write_new_file(&self.memory_root, &tx_journal.path, &[])?;
            }
            if self.fault == Some(FaultPoint::DuringJournalHalfLine) {
                self.fault = None;
                self.poisoned = true;
                let half = line_bytes.len() / 2;
                if half > 0 {
                    memio::append_bytes(&self.memory_root, &tx_journal.path, &line_bytes[..half])?;
                }
                return Err(StoreError::InjectedCrash(FaultPoint::DuringJournalHalfLine));
            }
            memio::append_bytes(&self.memory_root, &tx_journal.path, &line_bytes)?;
            let mut full =
                memio::read_bytes(&self.memory_root, &tx_journal.path)?.unwrap_or_default();
            journal_result = Some((tx_journal.path.clone(), std::mem::take(&mut full)));
            let _ = planned_journal;
        }
        // Step 4b: append change-history line bytes.
        let mut changes_result: Option<(String, Vec<u8>)> = None;
        if let Some(tx_changes) = &tx.changes {
            let new_rel = format!("{}.new", tx_changes.path);
            let line_bytes = memio::read_bytes(&self.memory_root, &new_rel)?
                .ok_or_else(|| StoreError::CorruptStore(format!("missing {new_rel}")))?;
            if line_bytes.len() as u64 != tx_changes.line_bytes {
                return Err(StoreError::CorruptStore(
                    "change temporary byte count mismatch".to_owned(),
                ));
            }
            if memio::file_len(&self.memory_root, &tx_changes.path)?.is_none() {
                memio::write_new_file(&self.memory_root, &tx_changes.path, &[])?;
            }
            if self.fault == Some(FaultPoint::DuringChangeHalfLine) {
                self.fault = None;
                self.poisoned = true;
                let half = line_bytes.len() / 2;
                if half > 0 {
                    memio::append_bytes(&self.memory_root, &tx_changes.path, &line_bytes[..half])?;
                }
                return Err(StoreError::InjectedCrash(FaultPoint::DuringChangeHalfLine));
            }
            memio::append_bytes(&self.memory_root, &tx_changes.path, &line_bytes)?;
            let mut full =
                memio::read_bytes(&self.memory_root, &tx_changes.path)?.unwrap_or_default();
            changes_result = Some((tx_changes.path.clone(), std::mem::take(&mut full)));
        }
        self.inject(FaultPoint::BeforeDeleteTx)?;

        // Step 5: cleanup journal/change temp, fsync, delete tx.
        if let Some(tx_journal) = &tx.journal {
            memio::remove_file_if_exists(&self.memory_root, &format!("{}.new", tx_journal.path))?;
        }
        if let Some(tx_changes) = &tx.changes {
            memio::remove_file_if_exists(&self.memory_root, &format!("{}.new", tx_changes.path))?;
        }
        memio::remove_file_if_exists(&self.memory_root, TX_FILE)?;
        memio::fsync_dir(&self.memory_root, TX_DIR)?;
        self.inject(FaultPoint::AfterDeleteTx)?;

        // Success: apply in-memory state and publish a new snapshot.
        self.state = planned.state.clone();
        let new_hashes = tx
            .files
            .iter()
            .map(|(rel, file)| (rel.clone(), file.new_hash.clone()))
            .collect::<Vec<_>>();
        let mut written_pages = Vec::new();
        for (path, page) in planned.pages {
            if path.is_archive() {
                self.archive_pages.insert(path);
            } else {
                self.pages.insert(path.clone(), Arc::new(page));
                written_pages.push(path);
            }
        }
        for (rel, hash) in new_hashes {
            self.baseline.insert(rel, Some(hash));
        }
        if let Some((journal_rel, full_bytes)) = journal_result {
            self.baseline
                .insert(journal_rel, Some(memio::content_hash(&full_bytes)));
        }
        if let Some((changes_rel, full_bytes)) = changes_result {
            self.baseline
                .insert(changes_rel, Some(memio::content_hash(&full_bytes)));
        }
        if let Some(planned_change) = &planned.changes {
            self.change_records.push(planned_change.record.clone());
            self.history_digest_matches = true;
        }
        if let Some(planned_journal) = &planned.journal
            && let Some(index) = &mut self.journal_index
        {
            index.insert(
                planned_journal.line.root_turn_id.as_str().to_owned(),
                planned_journal.line.date.clone(),
            );
        }
        let view = Arc::new(MemoryView::new(
            self.bot_id.clone(),
            self.state.revision,
            self.change_records.clone(),
            self.history_continuous,
            self.history_digest_matches,
            true,
            self.pages.clone(),
            self.archive_paths(),
            self.diagnostics.clone(),
            Some(self.memory_root.clone()),
        ));
        self.view_handle.replace(view);
        Ok(CommitReport {
            warnings: planned.warnings,
            written_pages,
            journal_appended: planned.journal.is_some(),
            change_appended: planned.changes.is_some(),
            revision: self.state.revision,
        })
    }

    fn archive_paths(&self) -> BTreeSet<PagePath> {
        self.archive_pages.clone()
    }
}

/// Path of the memory root for a bot under a home directory (host-internal).
pub fn memory_root_for(home: &Path, bot_id: &BotId) -> PathBuf {
    home.join("bots").join(bot_id.as_str()).join("memory")
}

fn decode_page_bytes(bytes: &[u8], rel: &str) -> Result<String, StoreError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| StoreError::CorruptStore(format!("page {rel} is not UTF-8")))?
        .to_owned();
    memio::validate_text(&text)
        .map_err(|_| StoreError::CorruptStore(format!("page {rel} contains binary bytes")))?;
    Ok(text)
}

fn merge_max(target: &mut [u64; 3], source: &[u64; 3]) {
    for index in 0..3 {
        if source[index] > target[index] {
            target[index] = source[index];
        }
    }
}

fn mark_cross_page_duplicates(pages: &mut BTreeMap<PagePath, Arc<Page>>) {
    let mut owners: BTreeMap<EntryId, Vec<PagePath>> = BTreeMap::new();
    for (path, page) in pages.iter() {
        for entry in &page.entries {
            owners.entry(entry.id).or_default().push(path.clone());
        }
    }
    let mut duplicated_pages: BTreeSet<PagePath> = BTreeSet::new();
    for ids in owners.values() {
        if ids.len() > 1 {
            for path in ids {
                duplicated_pages.insert(path.clone());
            }
        }
    }
    for path in duplicated_pages {
        if let Some(page) = pages.get_mut(&path) {
            let mut cloned = (**page).clone();
            cloned.mark_degraded("duplicate entry id across pages");
            *page = Arc::new(cloned);
        }
    }
}

fn cleanup_orphan_new_files(
    memory_root: &Path,
    diagnostics: &mut Vec<String>,
) -> Result<(), StoreError> {
    let files = memio::list_files_recursive(memory_root, "")?;
    for rel in files {
        if (rel.ends_with(".new") || rel.ends_with(".tmp"))
            && memio::remove_file_if_exists(memory_root, &rel)?
        {
            diagnostics.push(format!("removed orphan temp file {rel}"));
        }
    }
    Ok(())
}

fn quarantine_corrupt_state(memory_root: &Path) -> Result<(), StoreError> {
    if memio::file_len(memory_root, STATE_FILE)?.is_some() {
        // Rename/replace state.corrupt atomically; remove symlink risk via fs layer.
        let _ = memio::remove_file_if_exists(memory_root, STATE_CORRUPT_FILE)?;
        memio::rename_file(memory_root, STATE_FILE, STATE_CORRUPT_FILE)?;
    }
    Ok(())
}

// --- redo transaction record -------------------------------------------------

#[derive(Debug, Clone)]
struct TxFile {
    old_hash: Option<String>,
    new_hash: String,
}

#[derive(Debug, Clone)]
struct TxStream {
    path: String,
    base_len: u64,
    base_hash: String,
    line_bytes: u64,
}

#[derive(Debug, Clone)]
struct TxRecord {
    schema_version: u32,
    files: BTreeMap<String, TxFile>,
    journal: Option<TxStream>,
    changes: Option<TxStream>,
}

impl TxRecord {
    fn to_json_string(&self) -> String {
        let files = self
            .files
            .iter()
            .map(|(path, file)| {
                (
                    path.clone(),
                    json!({
                        "old_hash": file.old_hash,
                        "new_hash": file.new_hash,
                    }),
                )
            })
            .collect::<Map<String, Value>>();
        let stream_json = |stream: &Option<TxStream>| {
            stream.as_ref().map(|stream| {
                json!({
                    "path": stream.path,
                    "base_len": stream.base_len,
                    "base_hash": stream.base_hash,
                    "line_bytes": stream.line_bytes,
                })
            })
        };
        let journal = stream_json(&self.journal);
        let changes = stream_json(&self.changes);
        let value = json!({
            "schema_version": self.schema_version,
            "files": files,
            "journal": journal,
            "changes": changes,
        });
        serde_json::to_string(&value).expect("tx JSON serialization")
    }

    fn parse(text: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let Value::Object(object) = value else {
            return Err("tx must be an object".to_owned());
        };
        for key in ["schema_version", "files", "journal", "changes"] {
            if !object.contains_key(key) {
                return Err(format!("missing tx field {key}"));
            }
        }
        for key in object.keys() {
            if !matches!(
                key.as_str(),
                "schema_version" | "files" | "journal" | "changes"
            ) {
                return Err(format!("unknown tx field {key:?}"));
            }
        }
        let schema_version = object
            .get("schema_version")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| "invalid tx schema_version".to_owned())?;
        if schema_version != MEMORY_SCHEMA_VERSION {
            return Err(format!(
                "tx schema_version mismatch: expected {MEMORY_SCHEMA_VERSION}, found {schema_version}"
            ));
        }
        let Value::Object(files_object) = object.get("files").expect("checked") else {
            return Err("tx files must be an object".to_owned());
        };
        let mut files = BTreeMap::new();
        for (path, file_value) in files_object {
            if path != STATE_FILE && PagePath::parse(path).is_err() {
                return Err(format!("invalid tx file path {path:?}"));
            }
            let Value::Object(file_object) = file_value else {
                return Err("tx file entry must be an object".to_owned());
            };
            for key in file_object.keys() {
                if !matches!(key.as_str(), "old_hash" | "new_hash") {
                    return Err(format!("unknown tx file field {key:?}"));
                }
            }
            let old_hash = match file_object.get("old_hash") {
                Some(Value::Null) | None => None,
                Some(Value::String(text)) => Some(text.clone()),
                Some(_) => return Err("invalid tx old_hash".to_owned()),
            };
            let new_hash = match file_object.get("new_hash") {
                Some(Value::String(text)) => text.clone(),
                _ => return Err("invalid tx new_hash".to_owned()),
            };
            files.insert(path.clone(), TxFile { old_hash, new_hash });
        }
        let journal = parse_tx_stream(object.get("journal").expect("checked"), "journal")?;
        if let Some(stream) = &journal {
            validate_journal_rel(&stream.path)?;
        }
        let changes = parse_tx_stream(object.get("changes").expect("checked"), "changes")?;
        if let Some(stream) = &changes
            && stream.path != CHANGES_FILE
        {
            return Err("tx changes path must equal changes.jsonl".to_owned());
        }
        Ok(Self {
            schema_version,
            files,
            journal,
            changes,
        })
    }
}

fn parse_tx_stream(value: &Value, label: &str) -> Result<Option<TxStream>, String> {
    match value {
        Value::Null => Ok(None),
        Value::Object(stream_object) => {
            for key in stream_object.keys() {
                if !matches!(
                    key.as_str(),
                    "path" | "base_len" | "base_hash" | "line_bytes"
                ) {
                    return Err(format!("unknown tx {label} field {key:?}"));
                }
            }
            let path = match stream_object.get("path") {
                Some(Value::String(text)) => text.clone(),
                _ => return Err(format!("invalid tx {label} path")),
            };
            let base_len = stream_object
                .get("base_len")
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("invalid tx {label} base_len"))?;
            let base_hash = match stream_object.get("base_hash") {
                Some(Value::String(text)) => text.clone(),
                _ => return Err(format!("invalid tx {label} base_hash")),
            };
            let line_bytes = stream_object
                .get("line_bytes")
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("invalid tx {label} line_bytes"))?;
            Ok(Some(TxStream {
                path,
                base_len,
                base_hash,
                line_bytes,
            }))
        }
        _ => Err(format!("tx {label} must be object or null")),
    }
}

fn validate_journal_rel(path: &str) -> Result<(), String> {
    let Some(rest) = path.strip_prefix("journal/") else {
        return Err("tx journal path outside journal directory".to_owned());
    };
    let Some(stem) = rest.strip_suffix(".jsonl") else {
        return Err("tx journal path must end with .jsonl".to_owned());
    };
    if journal_rel_path(stem)
        .map(|rel| rel != path)
        .unwrap_or(true)
    {
        return Err("tx journal path has invalid date".to_owned());
    }
    Ok(())
}

fn read_tx(memory_root: &Path) -> Result<TxRecord, String> {
    let bytes = memio::read_bytes(memory_root, TX_FILE)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "tx file missing".to_owned())?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "tx is not UTF-8".to_owned())?;
    TxRecord::parse(text)
}

fn recover_tx(memory_root: &Path, tx: &TxRecord) -> Result<(), Vec<String>> {
    let map_err = |label: &str, error: memio::FsError| vec![format!("{label}: {}", error)];
    for (rel, file) in &tx.files {
        let current = memio::read_bytes(memory_root, rel).map_err(|error| map_err(rel, error))?;
        let current_hash = current.as_deref().map(memio::content_hash);
        if current_hash.as_deref() == Some(file.new_hash.as_str()) {
            continue;
        }
        if current_hash != file.old_hash {
            return Err(vec![format!(
                "external modification detected during recovery for {rel}; fail-closed"
            )]);
        }
        let new_rel = format!("{rel}.new");
        let new_bytes = match memio::read_bytes(memory_root, &new_rel) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                return Err(vec![format!(
                    "missing .new file during recovery for {rel}; fail-closed"
                )]);
            }
            Err(error) => return Err(map_err(&new_rel, error)),
        };
        if memio::content_hash(&new_bytes) != file.new_hash {
            return Err(vec![format!(
                "hash mismatch for .new file during recovery for {rel}; fail-closed"
            )]);
        }
        memio::rename_file(memory_root, &new_rel, rel).map_err(|error| map_err(rel, error))?;
    }
    if let Some(journal) = &tx.journal {
        recover_tx_stream(memory_root, journal, "journal", |text| {
            JournalLine::from_line_str(text).is_ok()
        })?;
    }
    if let Some(changes) = &tx.changes {
        recover_tx_stream(memory_root, changes, "changes", |text| {
            ChangeRecord::from_line_str(text).is_ok()
        })?;
    }
    memio::remove_file_if_exists(memory_root, TX_FILE).map_err(|error| map_err(TX_FILE, error))?;
    memio::fsync_dir(memory_root, TX_DIR).map_err(|error| map_err(TX_DIR, error))?;
    Ok(())
}

fn recover_tx_stream(
    memory_root: &Path,
    stream: &TxStream,
    label: &str,
    validate_line: fn(&str) -> bool,
) -> Result<(), Vec<String>> {
    let map_err = |error: memio::FsError| vec![format!("{label}: {error}")];
    let current = memio::read_bytes(memory_root, &stream.path)
        .map_err(map_err)?
        .unwrap_or_default();
    let len = current.len() as u64;
    if len < stream.base_len {
        return Err(vec![format!(
            "{label} shorter than tx base_len for {}; fail-closed",
            stream.path
        )]);
    }
    let prefix = &current[..stream.base_len as usize];
    if memio::content_hash(prefix) != stream.base_hash {
        return Err(vec![format!(
            "{label} base hash mismatch for {}; fail-closed",
            stream.path
        )]);
    }
    let new_rel = format!("{}.new", stream.path);
    let expected = match memio::read_bytes(memory_root, &new_rel) {
        Ok(Some(bytes)) => {
            if bytes.len() as u64 != stream.line_bytes {
                return Err(vec![format!(
                    "{label} temporary byte count mismatch for {}; fail-closed",
                    stream.path
                )]);
            }
            Some(bytes)
        }
        Ok(None) => None,
        Err(error) => return Err(map_err(error)),
    };
    let suffix = &current[stream.base_len as usize..];
    if len == stream.base_len {
        let Some(expected) = expected else {
            return Err(vec![format!(
                "missing .new file during recovery for {}; fail-closed",
                stream.path
            )]);
        };
        if memio::file_len(memory_root, &stream.path)
            .map_err(map_err)?
            .is_none()
        {
            memio::write_new_file(memory_root, &stream.path, &expected).map_err(map_err)?;
        } else {
            memio::append_bytes(memory_root, &stream.path, &expected).map_err(map_err)?;
        }
    } else {
        let suffix_len = (len - stream.base_len) as usize;
        if suffix_len as u64 > stream.line_bytes {
            return Err(vec![format!(
                "{label} has extra bytes beyond tx line for {}; fail-closed",
                stream.path
            )]);
        }
        match expected {
            Some(expected) => {
                if suffix != &expected[..suffix_len] {
                    return Err(vec![format!(
                        "{label} partial line does not match tx temporary for {}; fail-closed",
                        stream.path
                    )]);
                }
                if suffix_len < expected.len() {
                    memio::append_bytes(memory_root, &stream.path, &expected[suffix_len..])
                        .map_err(map_err)?;
                }
            }
            None => {
                if suffix_len as u64 != stream.line_bytes {
                    return Err(vec![format!(
                        "missing .new file during partial recovery for {}; fail-closed",
                        stream.path
                    )]);
                }
                let text = std::str::from_utf8(suffix).map_err(|_| {
                    vec![format!(
                        "{label} recovered line is not UTF-8 for {}; fail-closed",
                        stream.path
                    )]
                })?;
                if !validate_line(text) {
                    return Err(vec![format!(
                        "{label} recovered line is malformed for {}; fail-closed",
                        stream.path
                    )]);
                }
            }
        }
    }
    let _ = memio::remove_file_if_exists(memory_root, &new_rel).map_err(map_err)?;
    Ok(())
}

fn record_date_for_root(memory_root: &Path, pages: &BTreeMap<PagePath, Arc<Page>>) -> String {
    if let Ok(Some(latest)) = journal::latest_journal_date(memory_root) {
        return latest;
    }
    let mut latest: Option<&str> = None;
    for page in pages.values() {
        for entry in &page.entries {
            if crate::memory::model::is_valid_date(&entry.date)
                && latest.is_none_or(|current| entry.date.as_str() > current)
            {
                latest = Some(entry.date.as_str());
            }
        }
    }
    latest.unwrap_or("1970-01-01").to_owned()
}

fn append_change_record_at_open(
    memory_root: &Path,
    record: &ChangeRecord,
) -> Result<(), StoreError> {
    let line = record.to_line_string().map_err(StoreError::CorruptStore)?;
    if memio::file_len(memory_root, CHANGES_FILE)?.is_none() {
        memio::write_new_file(memory_root, CHANGES_FILE, &[])?;
    }
    memio::append_bytes(memory_root, CHANGES_FILE, line.as_bytes())?;
    Ok(())
}
