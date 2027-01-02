//! `BotDirectory`: sole authoritative ownership forest for Bot threads.
//!
//! Spec: docs/architecture/kernel.md

use crate::bot::{BotRecord, BotStatus};
use agos_domain::{BotId, TaskTag, ThreadId};
use agos_thread::{Durability, LifecycleState, Ownership};
use std::collections::{HashMap, HashSet};
use std::fmt;

/// Thread kind recorded in the ownership tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThreadKind {
    /// Bot root thread (`parent = None`).
    Root,
    /// Source-owned subthread (`parent = Some(source)`).
    Subthread,
    /// Task thread (internal task or fork task).
    Task {
        /// Optional opaque task tag.
        tag: Option<TaskTag>,
        /// Thread durability.
        durability: Durability,
    },
}

impl ThreadKind {
    /// Durability of this kind (`Root`/`Subthread` are durable; tasks carry their own).
    pub fn durability(&self) -> Durability {
        match self {
            Self::Task { durability, .. } => *durability,
            Self::Root | Self::Subthread => Durability::Durable,
        }
    }

    /// Whether this node is an ephemeral task.
    pub fn is_ephemeral(&self) -> bool {
        self.durability() == Durability::Ephemeral
    }
}

/// Ownership tree node metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadMeta {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier (unique across the directory).
    pub thread_id: ThreadId,
    /// Parent thread according to ownership; `None` for Bot roots and detached tasks.
    pub parent: Option<ThreadId>,
    /// Thread base priority in `0..=255` (0 highest, 255 lowest).
    pub priority: u8,
    /// Thread kind.
    pub kind: ThreadKind,
    /// Durable lifecycle status.
    pub status: LifecycleState,
}

impl ThreadMeta {
    /// Construct an active Bot root thread.
    pub fn root(bot_id: BotId, thread_id: ThreadId, priority: u8) -> Self {
        Self {
            bot_id,
            thread_id,
            parent: None,
            priority,
            kind: ThreadKind::Root,
            status: LifecycleState::Active,
        }
    }

    /// Construct an active source-owned subthread.
    pub fn subthread(bot_id: BotId, thread_id: ThreadId, parent: ThreadId, priority: u8) -> Self {
        Self {
            bot_id,
            thread_id,
            parent: Some(parent),
            priority,
            kind: ThreadKind::Subthread,
            status: LifecycleState::Active,
        }
    }

    /// Construct an active task thread.
    ///
    /// `parent = Some` is a `SourceSubthread` task; `parent = None` is a
    /// `BotRootDetached` task owned by the Bot only.
    pub fn task(
        bot_id: BotId,
        thread_id: ThreadId,
        parent: Option<ThreadId>,
        priority: u8,
        tag: Option<TaskTag>,
        durability: Durability,
    ) -> Self {
        Self {
            bot_id,
            thread_id,
            parent,
            priority,
            kind: ThreadKind::Task { tag, durability },
            status: LifecycleState::Active,
        }
    }

    /// Convert to the persisted-state shape.
    pub fn to_persisted(&self) -> PersistedThreadState {
        PersistedThreadState {
            bot_id: self.bot_id.clone(),
            thread_id: self.thread_id.clone(),
            parent: self.parent.clone(),
            priority: self.priority,
            kind: self.kind.clone(),
            status: self.status,
        }
    }

    /// Build a directory node from a persisted-state shape.
    pub fn from_persisted(state: &PersistedThreadState) -> Self {
        Self {
            bot_id: state.bot_id.clone(),
            thread_id: state.thread_id.clone(),
            parent: state.parent.clone(),
            priority: state.priority,
            kind: state.kind.clone(),
            status: state.status,
        }
    }
}

/// Persisted thread ownership record consumed by restore/convergence planning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedThreadState {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Parent thread according to ownership, if any.
    pub parent: Option<ThreadId>,
    /// Thread base priority in `0..=255` (0 highest, 255 lowest).
    pub priority: u8,
    /// Thread kind.
    pub kind: ThreadKind,
    /// Durable lifecycle status.
    pub status: LifecycleState,
}

/// Pure persisted ownership snapshot fed into restore and restart convergence.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PersistedState {
    /// Persisted Bot lifecycle records.
    pub bots: Vec<BotRecord>,
    /// Persisted thread ownership records.
    pub threads: Vec<PersistedThreadState>,
}

impl PersistedState {
    /// Construct an empty persisted snapshot.
    pub fn new() -> Self {
        Self::default()
    }

    /// Plan restart convergence for this snapshot.
    pub fn restart_convergence(&self) -> Vec<CascadePlan> {
        crate::plan::plan_restart_convergence(self)
    }
}

/// Ownership directory validation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectoryError {
    /// Duplicate Bot id with differing record content.
    DuplicateBot(BotId),
    /// Attempt to re-create an already deleted Bot as active.
    BotDeleted(BotId),
    /// Parent or owner Bot is not registered.
    UnknownBot(BotId),
    /// Duplicate thread id with differing metadata.
    DuplicateThread(ThreadId),
    /// Parent thread is missing from the directory.
    ParentMissing(ThreadId),
    /// Parent chain contains a cycle.
    ParentCycle(ThreadId),
    /// Parent belongs to a different Bot.
    CrossBotParent {
        /// Child thread identifier.
        child: ThreadId,
        /// Parent thread identifier.
        parent: ThreadId,
    },
    /// Root or subthread kind does not match its parent field.
    InvalidParentForKind(ThreadId),
    /// Child priority is numerically lower than its source (higher priority).
    PriorityViolation {
        /// Child thread identifier.
        child: ThreadId,
        /// Parent thread identifier.
        parent: ThreadId,
    },
}

impl fmt::Display for DirectoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateBot(bot) => write!(f, "duplicate bot conflict: {bot}"),
            Self::BotDeleted(bot) => write!(f, "bot already deleted: {bot}"),
            Self::UnknownBot(bot) => write!(f, "unknown bot: {bot}"),
            Self::DuplicateThread(thread) => write!(f, "duplicate thread conflict: {thread}"),
            Self::ParentMissing(thread) => write!(f, "parent missing for thread: {thread}"),
            Self::ParentCycle(thread) => write!(f, "parent cycle detected at thread: {thread}"),
            Self::CrossBotParent { child, parent } => {
                write!(f, "cross-bot parent {parent} for child {child}")
            }
            Self::InvalidParentForKind(thread) => {
                write!(f, "invalid parent relationship for thread: {thread}")
            }
            Self::PriorityViolation { child, parent } => {
                write!(f, "child {child} outranks parent {parent}")
            }
        }
    }
}

impl std::error::Error for DirectoryError {}

/// Authoritative Bot ownership forest and Bot lifecycle directory.
#[derive(Debug, Default)]
pub struct BotDirectory {
    bots: HashMap<BotId, BotRecord>,
    threads: HashMap<ThreadId, ThreadMeta>,
    children: HashMap<ThreadId, HashSet<ThreadId>>,
    roots: HashMap<BotId, HashSet<ThreadId>>,
    by_bot: HashMap<BotId, HashSet<ThreadId>>,
}

impl BotDirectory {
    /// Construct an empty directory.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register (create or restore) a Bot record.
    ///
    /// A byte-identical duplicate registration is an idempotent no-op returning
    /// `Ok(false)`. A conflicting record returns [`DirectoryError::DuplicateBot`];
    /// resurrecting a deleted Bot returns [`DirectoryError::BotDeleted`].
    pub fn register_bot(&mut self, record: BotRecord) -> Result<bool, DirectoryError> {
        match self.bots.get(&record.bot_id) {
            None => {
                self.bots.insert(record.bot_id.clone(), record);
                Ok(true)
            }
            Some(existing) if *existing == record => Ok(false),
            Some(existing) => {
                if existing.status == BotStatus::Deleted && record.status == BotStatus::Active {
                    Err(DirectoryError::BotDeleted(record.bot_id))
                } else {
                    Err(DirectoryError::DuplicateBot(record.bot_id))
                }
            }
        }
    }

    /// Monotonically mark a Bot deleted.
    ///
    /// Returns `true` only for `Active -> Deleted`; unknown or already-deleted
    /// Bots are idempotent no-ops returning `false`.
    pub fn mark_bot_deleted(&mut self, bot_id: &BotId) -> bool {
        match self.bots.get_mut(bot_id) {
            Some(record) => record.delete(),
            None => false,
        }
    }

    /// Look up a Bot record.
    pub fn bot(&self, bot_id: &BotId) -> Option<&BotRecord> {
        self.bots.get(bot_id)
    }

    /// Register (create or restore) a thread node.
    ///
    /// Parent-first order is required for new nodes. A byte-identical duplicate
    /// registration is an idempotent no-op returning `Ok(false)`; a conflicting
    /// duplicate returns [`DirectoryError::DuplicateThread`].
    ///
    /// Rules: the owning Bot must exist; the parent (when present) must exist
    /// and belong to the same Bot; `Root` must have no parent; `Subthread` must
    /// have a parent; `Task` may be source-owned (`Some`) or detached (`None`);
    /// a child's numeric priority must be `>=` its source's priority so it never
    /// outranks the source.
    pub fn register_thread(&mut self, meta: ThreadMeta) -> Result<bool, DirectoryError> {
        if let Some(existing) = self.threads.get(&meta.thread_id) {
            if *existing == meta {
                return Ok(false);
            }
            return Err(DirectoryError::DuplicateThread(meta.thread_id));
        }
        if !self.bots.contains_key(&meta.bot_id) {
            return Err(DirectoryError::UnknownBot(meta.bot_id));
        }
        match (&meta.kind, &meta.parent) {
            (ThreadKind::Root, Some(_)) | (ThreadKind::Subthread, None) => {
                return Err(DirectoryError::InvalidParentForKind(meta.thread_id));
            }
            _ => {}
        }
        if let Some(parent_id) = &meta.parent {
            let Some(parent) = self.threads.get(parent_id) else {
                return Err(DirectoryError::ParentMissing(meta.thread_id));
            };
            if parent.bot_id != meta.bot_id {
                return Err(DirectoryError::CrossBotParent {
                    child: meta.thread_id,
                    parent: parent_id.clone(),
                });
            }
            if meta.priority < parent.priority {
                return Err(DirectoryError::PriorityViolation {
                    child: meta.thread_id,
                    parent: parent_id.clone(),
                });
            }
        }
        let bot_id = meta.bot_id.clone();
        let thread_id = meta.thread_id.clone();
        let parent = meta.parent.clone();
        self.threads.insert(thread_id.clone(), meta);
        self.children.entry(thread_id.clone()).or_default();
        self.by_bot
            .entry(bot_id.clone())
            .or_default()
            .insert(thread_id.clone());
        match parent {
            Some(parent_id) => {
                self.children
                    .entry(parent_id)
                    .or_default()
                    .insert(thread_id);
            }
            None => {
                self.roots.entry(bot_id).or_default().insert(thread_id);
            }
        }
        Ok(true)
    }

    /// Monotonically update a thread lifecycle status.
    ///
    /// Allowed transitions are upgrades only: `Active -> Terminated`,
    /// `Active -> Deleted`, and `Terminated -> Deleted`. Downgrades, repeated
    /// application, and unknown threads return `false` without mutating state.
    pub fn set_thread_status(&mut self, thread_id: &ThreadId, status: LifecycleState) -> bool {
        let Some(meta) = self.threads.get_mut(thread_id) else {
            return false;
        };
        if status_rank(status) <= status_rank(meta.status) {
            return false;
        }
        meta.status = status;
        true
    }

    /// Remove an ephemeral task node in O(1) without a tombstone or persistence row.
    ///
    /// Only leaf ephemeral `Task` nodes are removable. Unknown threads, durable
    /// nodes, and ephemeral nodes that still own children are idempotent no-ops
    /// returning `false` (no cascade, no status change, no tombstone). Removal
    /// touches only direct map/set entries for the node, its parent adjacency
    /// entry, and the Bot/root index entries.
    pub fn remove_thread(&mut self, thread_id: &ThreadId) -> bool {
        let Some(meta) = self.threads.get(thread_id) else {
            return false;
        };
        if !meta.kind.is_ephemeral() {
            return false;
        }
        let has_children = self
            .children
            .get(thread_id)
            .is_some_and(|children| !children.is_empty());
        if has_children {
            return false;
        }
        let Some(meta) = self.threads.remove(thread_id) else {
            return false;
        };
        self.children.remove(thread_id);
        if let Some(parent_id) = meta.parent.as_ref() {
            if let Some(siblings) = self.children.get_mut(parent_id) {
                siblings.remove(thread_id);
            }
        } else if let Some(roots) = self.roots.get_mut(&meta.bot_id) {
            roots.remove(thread_id);
        }
        if let Some(bot_threads) = self.by_bot.get_mut(&meta.bot_id) {
            bot_threads.remove(thread_id);
        }
        true
    }

    /// Roll back a newly registered leaf thread node after a failed creation.
    ///
    /// Unlike [`Self::remove_thread`] this accepts durable nodes too, but only
    /// leaves (never a node with children); unknown/non-leaf nodes are
    /// idempotent no-ops returning `false`. The Bot itself must already exist.
    pub fn rollback_new_thread(&mut self, thread_id: &ThreadId) -> bool {
        let has_children = self
            .children
            .get(thread_id)
            .is_some_and(|children| !children.is_empty());
        if has_children {
            return false;
        }
        let Some(meta) = self.threads.remove(thread_id) else {
            return false;
        };
        self.children.remove(thread_id);
        if let Some(parent_id) = meta.parent.as_ref() {
            if let Some(siblings) = self.children.get_mut(parent_id) {
                siblings.remove(thread_id);
            }
        } else if let Some(roots) = self.roots.get_mut(&meta.bot_id) {
            roots.remove(thread_id);
        }
        if let Some(bot_threads) = self.by_bot.get_mut(&meta.bot_id) {
            bot_threads.remove(thread_id);
        }
        true
    }

    /// Look up one thread node.
    pub fn thread(&self, thread_id: &ThreadId) -> Option<&ThreadMeta> {
        self.threads.get(thread_id)
    }

    /// Whether a thread node is registered.
    pub fn contains_thread(&self, thread_id: &ThreadId) -> bool {
        self.threads.contains_key(thread_id)
    }

    /// Direct children of `thread_id`, sorted by thread id string ascending.
    pub fn children(&self, thread_id: &ThreadId) -> Vec<ThreadId> {
        let mut ids: Vec<ThreadId> = self
            .children
            .get(thread_id)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        sort_thread_ids(&mut ids);
        ids
    }

    /// Bot roots (`Root` threads and detached `Task` threads), sorted by id string.
    pub fn roots(&self, bot_id: &BotId) -> Vec<ThreadId> {
        let mut ids: Vec<ThreadId> = self
            .roots
            .get(bot_id)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        sort_thread_ids(&mut ids);
        ids
    }

    /// All registered threads of a Bot, sorted by thread id string ascending.
    pub fn bot_threads(&self, bot_id: &BotId) -> Vec<ThreadId> {
        let mut ids: Vec<ThreadId> = self
            .by_bot
            .get(bot_id)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        sort_thread_ids(&mut ids);
        ids
    }

    /// Ancestors from the nearest parent up to the root (excluding `thread_id`).
    pub fn ancestors(&self, thread_id: &ThreadId) -> Vec<ThreadId> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut current = self
            .threads
            .get(thread_id)
            .and_then(|meta| meta.parent.clone());
        while let Some(parent) = current {
            if !seen.insert(parent.clone()) {
                break;
            }
            out.push(parent.clone());
            current = self
                .threads
                .get(&parent)
                .and_then(|meta| meta.parent.clone());
        }
        out
    }

    /// Preorder subtree rooted at `thread_id` (including itself), siblings by id.
    ///
    /// Traversal is iterative so deep nesting never recurses on the call stack.
    pub fn subtree(&self, thread_id: &ThreadId) -> Vec<ThreadId> {
        if !self.threads.contains_key(thread_id) {
            return Vec::new();
        }
        self.preorder_from(thread_id)
    }

    /// Whether `ancestor` is a strict ancestor of `descendant`.
    pub fn is_ancestor(&self, ancestor: &ThreadId, descendant: &ThreadId) -> bool {
        self.ancestors(descendant).contains(ancestor)
    }

    /// Ownership relationship derived from kind and parent.
    ///
    /// `Root` and detached `Task` nodes (`parent = None`) are `BotRootDetached`;
    /// nodes with a parent are `SourceSubthread`.
    pub fn ownership(&self, thread_id: &ThreadId) -> Option<Ownership> {
        let meta = self.threads.get(thread_id)?;
        Some(if meta.parent.is_some() {
            Ownership::SourceSubthread
        } else {
            match meta.kind {
                ThreadKind::Root | ThreadKind::Task { .. } => Ownership::BotRootDetached,
                ThreadKind::Subthread => Ownership::SourceSubthread,
            }
        })
    }

    /// Whether `thread_id` is a registered ephemeral task.
    pub fn is_ephemeral(&self, thread_id: &ThreadId) -> bool {
        self.threads
            .get(thread_id)
            .is_some_and(|meta| meta.kind.is_ephemeral())
    }

    /// Restore a directory from a persisted snapshot (parent-first not required).
    pub fn from_records(state: &PersistedState) -> Result<Self, DirectoryError> {
        let mut directory = Self::new();
        for bot in &state.bots {
            directory.register_bot(bot.clone())?;
        }
        let mut unique: Vec<PersistedThreadState> = Vec::new();
        let mut seen: HashMap<ThreadId, PersistedThreadState> = HashMap::new();
        for thread in &state.threads {
            if let Some(existing) = seen.get(&thread.thread_id) {
                if existing != thread {
                    return Err(DirectoryError::DuplicateThread(thread.thread_id.clone()));
                }
                continue;
            }
            seen.insert(thread.thread_id.clone(), thread.clone());
            unique.push(thread.clone());
        }
        let mut remaining: Vec<PersistedThreadState> = unique;
        while !remaining.is_empty() {
            let mut progress = false;
            let mut deferred = Vec::new();
            for record in remaining {
                let parent_ready = match &record.parent {
                    None => true,
                    Some(parent) => directory.contains_thread(parent),
                };
                if parent_ready {
                    directory.register_thread(ThreadMeta::from_persisted(&record))?;
                    progress = true;
                } else {
                    deferred.push(record);
                }
            }
            if !progress {
                let first = &deferred[0];
                let parent_known = first
                    .parent
                    .as_ref()
                    .is_some_and(|parent| seen.contains_key(parent));
                let id = first.thread_id.clone();
                return Err(if parent_known {
                    DirectoryError::ParentCycle(id)
                } else {
                    DirectoryError::ParentMissing(id)
                });
            }
            remaining = deferred;
        }
        Ok(directory)
    }

    /// Alias of [`BotDirectory::from_records`] for restore call sites.
    pub fn restore_from_records(state: &PersistedState) -> Result<Self, DirectoryError> {
        Self::from_records(state)
    }

    /// Iterative deterministic preorder from an existing node.
    pub(crate) fn preorder_from(&self, root: &ThreadId) -> Vec<ThreadId> {
        let mut out = Vec::new();
        let mut stack = vec![root.clone()];
        while let Some(id) = stack.pop() {
            out.push(id.clone());
            let children = self.children(&id);
            for child in children.into_iter().rev() {
                stack.push(child);
            }
        }
        out
    }
}

/// Deterministic thread id ordering: plain string order of `thread_id.as_str()`.
pub fn cmp_thread_id(left: &ThreadId, right: &ThreadId) -> std::cmp::Ordering {
    left.as_str().cmp(right.as_str())
}

/// Sort thread ids ascending by plain id string.
pub fn sort_thread_ids(ids: &mut [ThreadId]) {
    ids.sort_by(cmp_thread_id);
}

fn status_rank(status: LifecycleState) -> u8 {
    match status {
        LifecycleState::Active => 0,
        LifecycleState::Terminated => 1,
        LifecycleState::Deleted => 2,
    }
}

use crate::plan::CascadePlan;
