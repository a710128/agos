//! Batch types and the pure `plan_batch` validator.
//!
//! Spec: docs/architecture/memory-store.md

use crate::memory::changes::{self, ChangeHints, ChangeOp, ChangeRecord};
use crate::memory::config::MemoryConfig;
use crate::memory::fs as memio;
use crate::memory::journal::{JournalError, JournalLine, journal_rel_path};
use crate::memory::model::{
    Entry, EntryId, EntryKind, EntryOrigin, EntryStatus, Page, PagePath, archive_page_for,
    is_valid_date, is_valid_evidence_ref, scan_entry_ids, validate_entry_body,
    validate_entry_fields,
};
use crate::memory::state::{MEMORY_SCHEMA_VERSION, State, StateError};
use agos_domain::BotId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Resolution outcome for one evidence reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceSource {
    /// The reference resolves to a user or client message in the source root turn.
    UserOrClient,
    /// The reference resolves only to assistant-authored output (rejected).
    AssistantOnly,
    /// The reference does not resolve to any source message or turn.
    Missing,
    /// The history source is unavailable (rejected).
    Unavailable,
}

/// Injected evidence resolver used by `plan_batch`.
///
/// Real history lookup is injected by S5b/kernel; tests use a fake resolver.
pub trait EvidenceResolver: Send + Sync {
    /// Resolve one `msg_`/`turn_` reference for a bot.
    fn resolve(&self, bot_id: &BotId, evidence: &str) -> EvidenceSource;
}

/// Resolver that rejects every reference (useful for isolated unit tests).
#[derive(Debug, Default)]
pub struct RejectAllEvidenceResolver;

impl EvidenceResolver for RejectAllEvidenceResolver {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> EvidenceSource {
        EvidenceSource::Missing
    }
}

/// Which actor owns a batch (controls protection rules).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BatchActor {
    /// Collector turn-end write.
    Collector,
    /// Tidy background write.
    Tidy,
    /// Direct user/host write (offline hand-edit surrogate in tests).
    User,
}

impl BatchActor {
    /// Whether this actor is an automatic operation subject to protection rules.
    pub fn is_automatic(self) -> bool {
        matches!(self, Self::Collector | Self::Tidy)
    }
}

/// Draft fields for a new entry version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryDraft {
    /// Entry date (`YYYY-MM-DD`).
    pub date: String,
    /// Origin recorded on the new entry.
    pub origin: EntryOrigin,
    /// Evidence references for the new entry.
    pub evidence: Vec<String>,
    /// Whether the new entry is pinned.
    pub pinned: bool,
    /// Entry body; first line is the summary.
    pub body: String,
}

impl EntryDraft {
    /// Construct a draft with `pinned=false`.
    pub fn new(
        date: impl Into<String>,
        origin: EntryOrigin,
        evidence: Vec<String>,
        body: impl Into<String>,
    ) -> Self {
        Self {
            date: date.into(),
            origin,
            evidence,
            pinned: false,
            body: body.into(),
        }
    }

    /// Set the pinned flag.
    pub fn pinned(mut self, pinned: bool) -> Self {
        self.pinned = pinned;
        self
    }
}

/// One memory page operation inside a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryOp {
    /// Add a new entry to a target page (allocating a new ID).
    AddEntry {
        /// Logical target page.
        target: PagePath,
        /// Fields for the new entry.
        draft: EntryDraft,
    },
    /// Supersede an entry with a new immutable version.
    UpdateEntry {
        /// Entry to supersede.
        id: EntryId,
        /// Fields for the new version.
        draft: EntryDraft,
    },
    /// Replace an entry with a new immutable version.
    ReplaceEntry {
        /// Entry to supersede.
        id: EntryId,
        /// Fields for the new version.
        draft: EntryDraft,
    },
    /// Merge two or more entries into one new version, superseding all inputs.
    MergeEntries {
        /// Entries to supersede.
        ids: Vec<EntryId>,
        /// Fields for the merged new version.
        draft: EntryDraft,
    },
    /// Archive ("forget") an entry into an archive page.
    ArchiveEntry {
        /// Entry to archive.
        id: EntryId,
    },
    /// Move an entry verbatim to another active page of the same kind.
    MoveEntry {
        /// Entry to move.
        id: EntryId,
        /// Logical target page.
        target: PagePath,
    },
    /// Set or preserve a page header (free-form text before the first entry).
    SetPageHeader {
        /// Target page.
        page: PagePath,
        /// New header text (without trailing newline).
        header: String,
    },
}

/// Optional state mutations applied by a batch.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StatePatch {
    /// Replacement pending manifest list (`None` keeps the current list).
    pub pending: Option<Vec<crate::memory::state::PendingManifest>>,
    /// Replacement tidy state (`None` keeps the current tidy state).
    pub tidy: Option<crate::memory::state::TidyState>,
}

/// One atomic memory commit request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    /// Batch actor (collector/tidy/user).
    pub actor: BatchActor,
    /// Optional single journal line appended by this batch.
    pub journal: Option<JournalLine>,
    /// Page operations applied in order.
    pub ops: Vec<MemoryOp>,
    /// Optional state replacement fields.
    pub state: StatePatch,
}

impl Batch {
    /// Construct an empty batch for an actor.
    pub fn new(actor: BatchActor) -> Self {
        Self {
            actor,
            journal: None,
            ops: Vec::new(),
            state: StatePatch::default(),
        }
    }

    /// Attach a journal line.
    pub fn with_journal(mut self, journal: JournalLine) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Attach page operations.
    pub fn with_ops(mut self, ops: Vec<MemoryOp>) -> Self {
        self.ops = ops;
        self
    }

    /// Attach a state patch.
    pub fn with_state(mut self, state: StatePatch) -> Self {
        self.state = state;
        self
    }
}

/// Pure planning model: current pages, state, evidence resolver, and config.
pub struct MemoryModel<'a> {
    /// Bot namespace.
    pub bot_id: &'a BotId,
    /// All active pages required for planning (archive pages included when targeted).
    pub pages: &'a BTreeMap<PagePath, Arc<Page>>,
    /// Current persistent state.
    pub state: &'a State,
    /// Injected evidence resolver.
    pub resolver: &'a dyn EvidenceResolver,
    /// Memory configuration (change summary bounds).
    pub config: &'a MemoryConfig,
}

/// Planned journal append bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedJournal {
    /// Validated journal line.
    pub line: JournalLine,
    /// Relative journal path for the line date.
    pub rel_path: String,
    /// Encoded JSONL line bytes.
    pub line_bytes: Vec<u8>,
}

/// Planned append of one change-history line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedChange {
    /// Validated logical change record.
    pub record: ChangeRecord,
    /// Encoded JSONL line bytes.
    pub line_bytes: Vec<u8>,
}

/// Result of pure batch planning: pages to write, next state, journal bytes, changes, warnings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedBatch {
    /// Warnings for skipped ops and degraded redirects.
    pub warnings: Vec<String>,
    /// Next state after applying the batch.
    pub state: State,
    /// Changed/new pages (full page objects; render for disk bytes).
    pub pages: BTreeMap<PagePath, Page>,
    /// Optional planned journal append.
    pub journal: Option<PlannedJournal>,
    /// Optional planned change-history append (present iff revision advances).
    pub changes: Option<PlannedChange>,
}

/// Pure batch validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    /// Invalid batch semantics.
    InvalidBatch(String),
    /// Invalid page path target.
    InvalidTarget(String),
    /// Invalid page header.
    InvalidHeader(String),
    /// Invalid entry draft.
    InvalidEntry(String),
    /// Invalid evidence reference format.
    InvalidEvidence {
        /// Rejected evidence token.
        evidence: String,
        /// Machine-readable reason.
        reason: &'static str,
    },
    /// An operation references a missing entry.
    EntryNotFound(EntryId),
    /// Modification of an archived entry is not allowed.
    EntryArchived(EntryId),
    /// Automatic operation targets a protected entry or creates one.
    ProtectedEntry(EntryId),
    /// Automatic operation targets content with protected entries.
    ProtectedContent(String),
    /// New entry version dropped existing evidence.
    EvidenceDropped {
        /// Entry whose evidence would be dropped.
        entry: EntryId,
        /// Missing evidence token.
        evidence: String,
    },
    /// State validation failure.
    InvalidState(StateError),
    /// Journal validation failure.
    InvalidJournal(JournalError),
    /// Post-operation layout invariant failure.
    LayoutViolation(String),
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidBatch(message) => write!(f, "invalid batch: {message}"),
            Self::InvalidTarget(message) => write!(f, "invalid target: {message}"),
            Self::InvalidHeader(message) => write!(f, "invalid header: {message}"),
            Self::InvalidEntry(message) => write!(f, "invalid entry: {message}"),
            Self::InvalidEvidence { evidence, reason } => {
                write!(f, "invalid evidence {evidence:?}: {reason}")
            }
            Self::EntryNotFound(id) => write!(f, "entry {id} not found"),
            Self::EntryArchived(id) => write!(f, "entry {id} is archived"),
            Self::ProtectedEntry(id) => write!(f, "entry {id} is protected"),
            Self::ProtectedContent(page) => write!(f, "protected content on page {page}"),
            Self::EvidenceDropped { entry, evidence } => {
                write!(f, "entry {entry} would drop evidence {evidence:?}")
            }
            Self::InvalidState(error) => write!(f, "invalid state: {error}"),
            Self::InvalidJournal(error) => write!(f, "invalid journal: {error}"),
            Self::LayoutViolation(message) => write!(f, "layout violation: {message}"),
        }
    }
}

impl std::error::Error for PlanError {}

impl From<StateError> for PlanError {
    fn from(error: StateError) -> Self {
        Self::InvalidState(error)
    }
}

impl From<JournalError> for PlanError {
    fn from(error: JournalError) -> Self {
        Self::InvalidJournal(error)
    }
}

fn page_mut<'a>(pages: &'a mut BTreeMap<PagePath, Arc<Page>>, path: &PagePath) -> &'a mut Page {
    let arc = pages
        .entry(path.clone())
        .or_insert_with(|| Arc::new(Page::empty(path.clone())));
    Arc::make_mut(arc)
}

fn find_entry_location(
    pages: &BTreeMap<PagePath, Arc<Page>>,
    id: EntryId,
) -> Option<(PagePath, bool, Option<Entry>)> {
    for (path, page) in pages {
        if let Some(entry) = page.entries.iter().find(|entry| entry.id == id) {
            return Some((path.clone(), page.degraded, Some(entry.clone())));
        }
        if page.degraded && page.raw_contains_id(id) {
            return Some((path.clone(), true, None));
        }
    }
    None
}

fn any_page_contains_id(pages: &BTreeMap<PagePath, Arc<Page>>, id: EntryId) -> bool {
    pages.values().any(|page| page.contains_entry(id))
}

fn collect_evidence(pages: &BTreeMap<PagePath, Arc<Page>>) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    for page in pages.values() {
        for entry in &page.entries {
            for item in &entry.evidence {
                set.insert(item.clone());
            }
        }
    }
    set
}

fn raise_next_ids_from_pages(
    pages: &BTreeMap<PagePath, Arc<Page>>,
    next_ids: &mut crate::memory::state::NextIds,
) {
    let mut floor = [0_u64; 3];
    for page in pages.values() {
        for entry in &page.entries {
            let index = match entry.id.kind {
                EntryKind::Rules => 0,
                EntryKind::Facts => 1,
                EntryKind::Knowledge => 2,
            };
            if entry.id.number > floor[index] {
                floor[index] = entry.id.number;
            }
        }
        if let Some(raw) = page.raw_snapshot() {
            let scanned = scan_entry_ids(raw);
            for index in 0..3 {
                if scanned[index] > floor[index] {
                    floor[index] = scanned[index];
                }
            }
        }
    }
    for (index, kind) in EntryKind::all().into_iter().enumerate() {
        let minimum = floor[index].saturating_add(1);
        next_ids.raise_to(kind, minimum.max(1));
    }
}

fn validate_draft(
    bot_id: &BotId,
    resolver: &dyn EvidenceResolver,
    draft: &EntryDraft,
    existing_evidence: &BTreeSet<String>,
) -> Result<(), PlanError> {
    if !is_valid_date(&draft.date) {
        return Err(PlanError::InvalidEntry(format!(
            "invalid entry date {:?}",
            draft.date
        )));
    }
    validate_entry_body(&draft.body).map_err(PlanError::InvalidEntry)?;
    if draft.evidence.is_empty() {
        return Err(PlanError::InvalidEntry(
            "entry must contain at least one evidence reference".to_owned(),
        ));
    }
    for item in &draft.evidence {
        if !is_valid_evidence_ref(item) {
            return Err(PlanError::InvalidEvidence {
                evidence: item.clone(),
                reason: "malformed reference",
            });
        }
        if existing_evidence.contains(item) {
            continue;
        }
        match resolver.resolve(bot_id, item) {
            EvidenceSource::UserOrClient => {}
            EvidenceSource::AssistantOnly => {
                return Err(PlanError::InvalidEvidence {
                    evidence: item.clone(),
                    reason: "assistant-only source",
                });
            }
            EvidenceSource::Missing => {
                return Err(PlanError::InvalidEvidence {
                    evidence: item.clone(),
                    reason: "not found",
                });
            }
            EvidenceSource::Unavailable => {
                return Err(PlanError::InvalidEvidence {
                    evidence: item.clone(),
                    reason: "resolver unavailable",
                });
            }
        }
    }
    Ok(())
}

fn check_automatic_draft(actor: BatchActor, draft: &EntryDraft) -> Result<(), PlanError> {
    if actor.is_automatic() && (draft.origin == EntryOrigin::User || draft.pinned) {
        return Err(PlanError::InvalidEntry(
            "automatic operation must not create user-origin or pinned entries".to_owned(),
        ));
    }
    Ok(())
}

fn overflow_page(
    kind: EntryKind,
    pages: &BTreeMap<PagePath, Arc<Page>>,
    original: &PagePath,
) -> PagePath {
    for index in 1..=10_000_u64 {
        let name = if index == 1 {
            "overflow".to_owned()
        } else {
            format!("overflow-{index}")
        };
        let candidate = format!("{}/{name}.md", kind.dir_name());
        let Ok(path) = PagePath::parse(&candidate) else {
            continue;
        };
        if &path == original {
            continue;
        }
        match pages.get(&path) {
            Some(page) if page.degraded => continue,
            _ => return path,
        }
    }
    PagePath::parse(&format!("{}/overflow.md", kind.dir_name()))
        .expect("overflow page path is valid")
}

/// Pure full validation and planning of one batch.
///
/// Validation failures return `Err` without touching disk; skipped degraded
/// operations and redirects are reported as warnings in the plan.
pub fn plan_batch(model: &MemoryModel<'_>, batch: &Batch) -> Result<PlannedBatch, PlanError> {
    let mut warnings: Vec<String> = Vec::new();
    let mut pages: BTreeMap<PagePath, Arc<Page>> = model.pages.clone();
    let mut next_ids = model.state.next_ids.clone();
    next_ids.validate()?;
    raise_next_ids_from_pages(&pages, &mut next_ids);
    let baseline_state_next = model.state.next_ids.clone();
    let mut existing_evidence = collect_evidence(&pages);

    let mut journal_plan = None;
    if let Some(line) = &batch.journal {
        line.validate()?;
        let rel_path = journal_rel_path(&line.date)?;
        let line_bytes = line.to_line_string()?.into_bytes();
        journal_plan = Some(PlannedJournal {
            line: line.clone(),
            rel_path,
            line_bytes,
        });
    }

    let pending = match &batch.state.pending {
        Some(pending) => pending.clone(),
        None => model.state.pending.clone(),
    };
    let tidy = match &batch.state.tidy {
        Some(tidy) => tidy.clone(),
        None => model.state.tidy.clone(),
    };
    State {
        schema_version: MEMORY_SCHEMA_VERSION,
        revision: model.state.revision,
        next_ids: next_ids.clone(),
        pending: pending.clone(),
        tidy: tidy.clone(),
    }
    .validate()?;

    let mut change_hints = ChangeHints::default();
    let initial_ids: BTreeSet<EntryId> = pages
        .values()
        .flat_map(|page| page.entries.iter().map(|entry| entry.id))
        .collect();

    for op in &batch.ops {
        match op {
            MemoryOp::AddEntry { target, draft } => {
                if target.is_archive() {
                    return Err(PlanError::InvalidTarget(format!(
                        "add target must be an active page, got {target}"
                    )));
                }
                check_automatic_draft(batch.actor, draft)?;
                let kind = target.kind();
                let mut effective_target = target.clone();
                let target_is_degraded =
                    pages.get(target).map(|page| page.degraded).unwrap_or(false);
                if target_is_degraded {
                    effective_target = overflow_page(kind, &pages, target);
                    warnings.push(format!(
                        "degraded_redirect: add to {target} redirected to {effective_target}"
                    ));
                }
                validate_draft(model.bot_id, model.resolver, draft, &existing_evidence)?;
                let number = loop {
                    let candidate = next_ids.allocate(kind);
                    let Some(id) = EntryId::new(kind, candidate) else {
                        continue;
                    };
                    if !any_page_contains_id(&pages, id) {
                        break candidate;
                    }
                };
                let Some(id) = EntryId::new(kind, number) else {
                    return Err(PlanError::InvalidEntry("entry id overflow".to_owned()));
                };
                let entry = Entry::new(
                    id,
                    EntryStatus::Active,
                    draft.date.clone(),
                    draft.origin,
                    draft.evidence.clone(),
                    draft.pinned,
                    None,
                    draft.body.clone(),
                );
                validate_entry_fields(&entry).map_err(PlanError::InvalidEntry)?;
                page_mut(&mut pages, &effective_target).entries.push(entry);
                for item in &draft.evidence {
                    existing_evidence.insert(item.clone());
                }
            }
            MemoryOp::UpdateEntry { id, draft } | MemoryOp::ReplaceEntry { id, draft } => {
                let Some((path, degraded, entry)) = find_entry_location(&pages, *id) else {
                    return Err(PlanError::EntryNotFound(*id));
                };
                if degraded {
                    warnings.push(format!(
                        "degraded_skip: update {id} skipped (degraded page)"
                    ));
                    continue;
                }
                if path.is_archive() {
                    return Err(PlanError::EntryArchived(*id));
                }
                let Some(entry) = entry else {
                    return Err(PlanError::EntryNotFound(*id));
                };
                if entry.status == EntryStatus::Archived {
                    return Err(PlanError::EntryArchived(*id));
                }
                if batch.actor.is_automatic() && entry.is_protected() {
                    return Err(PlanError::ProtectedEntry(*id));
                }
                check_automatic_draft(batch.actor, draft)?;
                for item in &entry.evidence {
                    if !draft.evidence.contains(item) {
                        return Err(PlanError::EvidenceDropped {
                            entry: *id,
                            evidence: item.clone(),
                        });
                    }
                }
                validate_draft(model.bot_id, model.resolver, draft, &existing_evidence)?;
                let kind = entry.id.kind;
                let new_id = allocate_new_id(&mut pages, &mut next_ids, kind)?;
                let superseded = Entry::new(
                    entry.id,
                    EntryStatus::Superseded,
                    entry.date.clone(),
                    entry.origin,
                    entry.evidence.clone(),
                    entry.pinned,
                    Some(new_id),
                    entry.body.clone(),
                );
                validate_entry_fields(&superseded).map_err(PlanError::InvalidEntry)?;
                replace_entry_in_page(page_mut(&mut pages, &path), *id, superseded);
                let new_entry = Entry::new(
                    new_id,
                    EntryStatus::Active,
                    draft.date.clone(),
                    draft.origin,
                    draft.evidence.clone(),
                    draft.pinned,
                    None,
                    draft.body.clone(),
                );
                validate_entry_fields(&new_entry).map_err(PlanError::InvalidEntry)?;
                page_mut(&mut pages, &path).entries.push(new_entry);
                change_hints
                    .new_refs
                    .insert(new_id.to_string(), ChangeOp::Updated);
                for item in &draft.evidence {
                    existing_evidence.insert(item.clone());
                }
            }
            MemoryOp::MergeEntries { ids, draft } => {
                if ids.len() < 2 {
                    return Err(PlanError::InvalidBatch(
                        "merge requires at least two entries".to_owned(),
                    ));
                }
                let mut unique = BTreeSet::new();
                for id in ids {
                    if !unique.insert(*id) {
                        return Err(PlanError::InvalidBatch(format!(
                            "merge contains duplicate id {id}"
                        )));
                    }
                }
                let mut located = Vec::new();
                let mut degraded_any = false;
                for id in ids {
                    let Some((path, degraded, entry)) = find_entry_location(&pages, *id) else {
                        return Err(PlanError::EntryNotFound(*id));
                    };
                    if degraded || entry.is_none() {
                        degraded_any = true;
                        break;
                    }
                    if path.is_archive() {
                        return Err(PlanError::EntryArchived(*id));
                    }
                    let entry = entry.expect("checked");
                    if entry.status == EntryStatus::Archived {
                        return Err(PlanError::EntryArchived(*id));
                    }
                    located.push((path, entry));
                }
                if degraded_any {
                    warnings.push(format!(
                        "degraded_skip: merge {:?} skipped (degraded page)",
                        ids
                    ));
                    continue;
                }
                let kind = located[0].1.id.kind;
                for (_, entry) in &located {
                    if entry.id.kind != kind {
                        return Err(PlanError::InvalidBatch(
                            "merge entries must share one kind".to_owned(),
                        ));
                    }
                    if batch.actor.is_automatic() && entry.is_protected() {
                        return Err(PlanError::ProtectedEntry(entry.id));
                    }
                    for item in &entry.evidence {
                        if !draft.evidence.contains(item) {
                            return Err(PlanError::EvidenceDropped {
                                entry: entry.id,
                                evidence: item.clone(),
                            });
                        }
                    }
                }
                check_automatic_draft(batch.actor, draft)?;
                validate_draft(model.bot_id, model.resolver, draft, &existing_evidence)?;
                let new_id = allocate_new_id(&mut pages, &mut next_ids, kind)?;
                let target_path = located[0].0.clone();
                for (path, entry) in &located {
                    let superseded = Entry::new(
                        entry.id,
                        EntryStatus::Superseded,
                        entry.date.clone(),
                        entry.origin,
                        entry.evidence.clone(),
                        entry.pinned,
                        Some(new_id),
                        entry.body.clone(),
                    );
                    validate_entry_fields(&superseded).map_err(PlanError::InvalidEntry)?;
                    replace_entry_in_page(page_mut(&mut pages, path), entry.id, superseded);
                }
                let new_entry = Entry::new(
                    new_id,
                    EntryStatus::Active,
                    draft.date.clone(),
                    draft.origin,
                    draft.evidence.clone(),
                    draft.pinned,
                    None,
                    draft.body.clone(),
                );
                validate_entry_fields(&new_entry).map_err(PlanError::InvalidEntry)?;
                page_mut(&mut pages, &target_path).entries.push(new_entry);
                change_hints
                    .new_refs
                    .insert(new_id.to_string(), ChangeOp::Merged);
                for item in &draft.evidence {
                    existing_evidence.insert(item.clone());
                }
            }
            MemoryOp::ArchiveEntry { id } => {
                let Some((path, degraded, entry)) = find_entry_location(&pages, *id) else {
                    return Err(PlanError::EntryNotFound(*id));
                };
                if degraded {
                    warnings.push(format!(
                        "degraded_skip: archive {id} skipped (degraded page)"
                    ));
                    continue;
                }
                if path.is_archive() {
                    return Err(PlanError::EntryArchived(*id));
                }
                let Some(entry) = entry else {
                    return Err(PlanError::EntryNotFound(*id));
                };
                if entry.status == EntryStatus::Archived {
                    return Err(PlanError::EntryArchived(*id));
                }
                if batch.actor.is_automatic() && entry.is_protected() {
                    return Err(PlanError::ProtectedEntry(*id));
                }
                if batch.actor == BatchActor::Tidy
                    && pages
                        .get(&path)
                        .map(|page| page.is_frozen())
                        .unwrap_or(false)
                {
                    warnings.push(format!(
                        "frozen_skip: archive {id} skipped (frozen page {path})"
                    ));
                    continue;
                }
                let archive_path = archive_page_for(entry.id.kind, &entry.date)
                    .map_err(|error| PlanError::InvalidBatch(error.to_string()))?;
                if pages
                    .get(&archive_path)
                    .map(|page| page.degraded)
                    .unwrap_or(false)
                {
                    warnings.push(format!(
                        "degraded_skip: archive {id} skipped (degraded archive page {archive_path})"
                    ));
                    continue;
                }
                let archived = Entry::new(
                    entry.id,
                    EntryStatus::Archived,
                    entry.date.clone(),
                    entry.origin,
                    entry.evidence.clone(),
                    entry.pinned,
                    entry.superseded_by,
                    entry.body.clone(),
                );
                validate_entry_fields(&archived).map_err(PlanError::InvalidEntry)?;
                remove_entry_from_page(page_mut(&mut pages, &path), *id);
                page_mut(&mut pages, &archive_path).entries.push(archived);
            }
            MemoryOp::MoveEntry { id, target } => {
                if target.is_archive() {
                    return Err(PlanError::InvalidTarget(format!(
                        "move target must be an active page, got {target}"
                    )));
                }
                let Some((path, degraded, entry)) = find_entry_location(&pages, *id) else {
                    return Err(PlanError::EntryNotFound(*id));
                };
                if degraded {
                    warnings.push(format!("degraded_skip: move {id} skipped (degraded page)"));
                    continue;
                }
                if path.is_archive() {
                    return Err(PlanError::EntryArchived(*id));
                }
                let Some(entry) = entry else {
                    return Err(PlanError::EntryNotFound(*id));
                };
                if entry.status == EntryStatus::Archived {
                    return Err(PlanError::EntryArchived(*id));
                }
                if entry.id.kind != target.kind() {
                    return Err(PlanError::InvalidTarget(format!(
                        "move target kind {} differs from entry kind {}",
                        target.kind().dir_name(),
                        entry.id.kind.dir_name()
                    )));
                }
                if pages.get(target).map(|page| page.degraded).unwrap_or(false) {
                    warnings.push(format!(
                        "degraded_skip: move {id} skipped (degraded target {target})"
                    ));
                    continue;
                }
                if batch.actor == BatchActor::Tidy {
                    let source_frozen = pages
                        .get(&path)
                        .map(|page| page.is_frozen())
                        .unwrap_or(false);
                    let target_frozen = pages
                        .get(target)
                        .map(|page| page.is_frozen())
                        .unwrap_or(false);
                    if source_frozen || target_frozen {
                        warnings.push(format!("frozen_skip: move {id} skipped (frozen page)"));
                        continue;
                    }
                }
                if &path == target {
                    continue;
                }
                change_hints.moves.push(changes::MoveHint {
                    ref_id: entry.id.to_string(),
                    kind: entry.id.kind.dir_name().to_owned(),
                    from: path.as_str().to_owned(),
                    target: target.as_str().to_owned(),
                    summary: entry.summary().to_owned(),
                });
                remove_entry_from_page(page_mut(&mut pages, &path), *id);
                page_mut(&mut pages, target).entries.push(entry);
            }
            MemoryOp::SetPageHeader { page, header } => {
                if page.is_archive() {
                    return Err(PlanError::InvalidTarget(format!(
                        "archive page header is read-only: {page}"
                    )));
                }
                if let Err(error) = memio::validate_text(header) {
                    return Err(PlanError::InvalidHeader(error.to_string()));
                }
                if header
                    .lines()
                    .any(|line| line.starts_with("## ") && EntryId::parse(&line[3..]).is_some())
                {
                    return Err(PlanError::InvalidHeader(
                        "header must not contain an entry header line".to_owned(),
                    ));
                }
                if let Some(existing) = pages.get(page) {
                    if existing.degraded {
                        warnings.push(format!(
                            "degraded_skip: set header on {page} skipped (degraded page)"
                        ));
                        continue;
                    }
                    if batch.actor.is_automatic() && existing.is_frozen() {
                        return Err(PlanError::ProtectedContent(page.to_string()));
                    }
                }
                let normalized = header.trim_end_matches('\n').to_owned();
                if let Some(existing) = pages.get_mut(page) {
                    Arc::make_mut(existing).header = normalized;
                } else {
                    pages.insert(
                        page.clone(),
                        Arc::new(Page::with_header(page.clone(), normalized)),
                    );
                }
            }
        }
    }

    // Layout conservation and ID uniqueness.
    for id in &initial_ids {
        let preserved = pages.values().any(|page| page.contains_entry(*id));
        if !preserved {
            return Err(PlanError::LayoutViolation(format!(
                "entry {id} disappeared from layout"
            )));
        }
    }
    let mut seen_healthy = BTreeSet::new();
    for page in pages.values() {
        if page.degraded {
            continue;
        }
        for entry in &page.entries {
            if !seen_healthy.insert(entry.id) {
                return Err(PlanError::LayoutViolation(format!(
                    "duplicate healthy entry id {}",
                    entry.id
                )));
            }
        }
    }
    for kind in EntryKind::all() {
        if next_ids.get(kind) < baseline_state_next.get(kind) {
            return Err(PlanError::LayoutViolation(
                "next_ids must be monotonic".to_owned(),
            ));
        }
    }
    raise_next_ids_from_pages(&pages, &mut next_ids);
    let mut changed_pages = BTreeMap::new();
    for (path, page) in &pages {
        let changed = match model.pages.get(path) {
            Some(original) => !Arc::ptr_eq(original, page),
            None => true,
        };
        if changed {
            changed_pages.insert(path.clone(), (**page).clone());
        }
    }

    let record_date = derive_record_date(model, batch, &pages);
    let summary_max_chars = model.config.change_block_summary_max_chars;
    let (next_revision, planned_changes) = match changes::diff_change_record(
        model.pages,
        &pages,
        &change_hints,
        changes::actor_for_batch(batch.actor),
        record_date,
        model.state.revision.saturating_add(1),
        summary_max_chars,
    ) {
        Some((record, line_bytes)) => (
            model.state.revision.saturating_add(1),
            Some(PlannedChange { record, line_bytes }),
        ),
        None => (model.state.revision, None),
    };
    let state = State {
        schema_version: MEMORY_SCHEMA_VERSION,
        revision: next_revision,
        next_ids,
        pending,
        tidy,
    };
    state.validate()?;

    Ok(PlannedBatch {
        warnings,
        state,
        pages: changed_pages,
        journal: journal_plan,
        changes: planned_changes,
    })
}

fn derive_record_date(
    model: &MemoryModel<'_>,
    batch: &Batch,
    pages: &BTreeMap<PagePath, Arc<Page>>,
) -> String {
    if let Some(journal) = &batch.journal
        && is_valid_date(&journal.date)
    {
        return journal.date.clone();
    }
    if let Some(run) = batch
        .state
        .tidy
        .as_ref()
        .and_then(|tidy| tidy.run.as_ref())
        .filter(|run| is_valid_date(&run.target_date))
    {
        return run.target_date.clone();
    }
    if let Some(run) = &model.state.tidy.run
        && is_valid_date(&run.target_date)
    {
        return run.target_date.clone();
    }
    let mut latest: Option<&str> = None;
    for page in pages.values() {
        for entry in &page.entries {
            if is_valid_date(&entry.date)
                && latest.is_none_or(|current| entry.date.as_str() > current)
            {
                latest = Some(entry.date.as_str());
            }
        }
    }
    latest.unwrap_or("1970-01-01").to_owned()
}

fn allocate_new_id(
    pages: &mut BTreeMap<PagePath, Arc<Page>>,
    next_ids: &mut crate::memory::state::NextIds,
    kind: EntryKind,
) -> Result<EntryId, PlanError> {
    loop {
        let number = next_ids.allocate(kind);
        let Some(id) = EntryId::new(kind, number) else {
            continue;
        };
        if !any_page_contains_id(pages, id) {
            return Ok(id);
        }
    }
}

fn replace_entry_in_page(page: &mut Page, id: EntryId, replacement: Entry) {
    if let Some(slot) = page.entries.iter_mut().find(|entry| entry.id == id) {
        *slot = replacement;
    }
}

fn remove_entry_from_page(page: &mut Page, id: EntryId) {
    page.entries.retain(|entry| entry.id != id);
}

/// Mechanical shard safety valve: when a page exceeds the hard byte/line
/// thresholds, move all complete entries into child shard pages as verbatim
/// `MoveEntry` operations. Degraded/frozen pages are never moved.
pub fn mechanical_shard_ops(
    page_path: &PagePath,
    page: &Page,
    config: &MemoryConfig,
) -> Option<Vec<MemoryOp>> {
    if page.degraded || page.is_frozen() || page.entries.is_empty() || page_path.is_archive() {
        return None;
    }
    let rendered = page.render();
    if rendered.len() <= config.shard_hard_bytes
        && rendered.lines().count() <= config.shard_hard_lines
    {
        return None;
    }
    let base = page_path.stem();
    let mut chunks: Vec<Vec<&Entry>> = Vec::new();
    let mut current: Vec<&Entry> = Vec::new();
    let mut current_bytes = 0_usize;
    let mut current_lines = 0_usize;
    for entry in &page.entries {
        let block = entry.render_canonical();
        let bytes = block.len() + 1;
        let lines = block.lines().count() + 1;
        let exceeds = !current.is_empty()
            && (current_bytes + bytes > config.shard_hard_bytes
                || current_lines + lines > config.shard_hard_lines);
        if exceeds {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
            current_lines = 0;
        }
        current.push(entry);
        current_bytes += bytes;
        current_lines += lines;
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    if chunks.len() < 2 {
        // Even an oversized single entry cannot be split further without
        // breaking entry integrity; keep it in place.
        return None;
    }
    let mut ops = Vec::new();
    let mut children = Vec::new();
    for (index, chunk) in chunks.into_iter().enumerate() {
        let child_name = format!("part-{:02}", index + 1);
        let child = format!("{base}/{child_name}.md");
        let target = PagePath::parse(&child).ok()?;
        children.push(target.as_str().to_owned());
        for entry in chunk {
            ops.push(MemoryOp::MoveEntry {
                id: entry.id,
                target: target.clone(),
            });
        }
    }
    // Keep a deterministic directory index in the parent page header. The renderer
    // also derives the shard directory from active pages, so both stay in sync.
    let mut header = page.header.trim_end_matches('\n').to_owned();
    if !header.is_empty() {
        header.push_str("\n\n");
    }
    header.push_str("Directory:\n");
    for child in &children {
        header.push_str("- page:");
        header.push_str(child);
        header.push('\n');
    }
    let header = header.trim_end_matches('\n').to_owned();
    ops.push(MemoryOp::SetPageHeader {
        page: page_path.clone(),
        header,
    });
    Some(ops)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::model::PagePath;
    use agos_domain::{DeterministicIdGenerator, IdGenerator};

    #[test]
    fn mechanical_shard_moves_all_entries_to_children() {
        // INV-MEM-17: mechanical shard safety valve moves complete entries without loss.
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let msg = ids.next_message_id().to_string();
        let mut entries = Vec::new();
        for index in 1..=6_u64 {
            entries.push(Entry::new(
                EntryId::new(EntryKind::Rules, index).unwrap(),
                EntryStatus::Active,
                "2027-01-01".to_owned(),
                EntryOrigin::Collect,
                vec![msg.clone()],
                false,
                None,
                format!("Summary {index}\nbody {index}"),
            ));
        }
        let path = PagePath::parse("rules.md").unwrap();
        let mut page = Page::empty(path.clone());
        page.header = "# Rules".to_owned();
        page.entries = entries;
        let config = MemoryConfig {
            shard_hard_bytes: 120,
            ..MemoryConfig::default()
        };
        let ops = mechanical_shard_ops(&path, &page, &config).expect("shard ops");
        assert!(ops.len() >= 2);
        let mut moved = BTreeSet::new();
        for op in &ops {
            if let MemoryOp::MoveEntry { id, .. } = op {
                moved.insert(*id);
            }
        }
        assert_eq!(moved.len(), 6);
    }
}
