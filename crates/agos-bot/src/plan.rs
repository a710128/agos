//! Deterministic pure cascade and restart-convergence plans.
//!
//! Spec: docs/architecture/kernel.md

use crate::bot::BotStatus;
use crate::directory::{BotDirectory, PersistedState, PersistedThreadState, cmp_thread_id};
use crate::host::CloseOp;
use agos_domain::{BotId, ThreadId};
use agos_thread::LifecycleState;
use std::collections::{HashMap, HashSet};

/// Action a plan entry asks the kernel to apply to one thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CascadeAction {
    /// Terminate an active thread (`Active -> Terminated`).
    Terminate,
    /// Delete a thread (`Active/Terminated -> Deleted`); never downgrades Deleted.
    Delete,
}

impl CascadeAction {
    /// Target lifecycle status reached after this action converges.
    pub fn target_status(self) -> LifecycleState {
        match self {
            Self::Terminate => LifecycleState::Terminated,
            Self::Delete => LifecycleState::Deleted,
        }
    }

    /// Convert to the host close operation.
    pub fn close_op(self) -> CloseOp {
        match self {
            Self::Terminate => CloseOp::Terminate,
            Self::Delete => CloseOp::Delete,
        }
    }
}

/// One ordered affected-thread entry in a cascade plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CascadeEntry {
    /// Target thread identifier.
    pub thread_id: ThreadId,
    /// Operation to apply.
    pub action: CascadeAction,
}

/// Ordered deterministic cascade plan (preorder, siblings by thread id string).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CascadePlan {
    /// Ordered entries to execute.
    pub entries: Vec<CascadeEntry>,
}

impl CascadePlan {
    /// Construct an empty plan.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the plan has no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Iterate entries in execution order.
    pub fn iter(&self) -> impl Iterator<Item = &CascadeEntry> {
        self.entries.iter()
    }

    /// Iterate affected thread identifiers in execution order.
    pub fn thread_ids(&self) -> impl Iterator<Item = &ThreadId> {
        self.entries.iter().map(|entry| &entry.thread_id)
    }

    /// Whether `thread_id` appears in this plan.
    pub fn contains(&self, thread_id: &ThreadId) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.thread_id == *thread_id)
    }
}

/// Ordered step in a Bot deletion plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BotCascadeStep {
    /// Publish the `bot.deleted` `BotEventBatch` before any thread close.
    PublishBotDeleted {
        /// Bot being deleted.
        bot_id: BotId,
    },
    /// Close one thread (forest preorder, siblings by thread id string).
    Thread(CascadeEntry),
}

/// Ordered Bot deletion plan: optional `bot.deleted` publish, then forest preorder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotCascadePlan {
    /// Bot whose deletion is planned.
    pub bot_id: BotId,
    /// Ordered steps; empty when unknown or already deleted.
    pub steps: Vec<BotCascadeStep>,
}

impl BotCascadePlan {
    /// Whether the plan has no steps.
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Whether the first step publishes `bot.deleted`.
    pub fn publishes_bot_deleted(&self) -> bool {
        matches!(
            self.steps.first(),
            Some(BotCascadeStep::PublishBotDeleted { .. })
        )
    }

    /// Number of thread close entries.
    pub fn thread_count(&self) -> usize {
        self.steps
            .iter()
            .filter(|step| matches!(step, BotCascadeStep::Thread(_)))
            .count()
    }

    /// Iterate thread entries in execution order.
    pub fn thread_entries(&self) -> impl Iterator<Item = &CascadeEntry> {
        self.steps.iter().filter_map(|step| match step {
            BotCascadeStep::Thread(entry) => Some(entry),
            BotCascadeStep::PublishBotDeleted { .. } => None,
        })
    }
}

/// Compute the next action for a thread given its current status and a required target.
///
/// Never downgrades: `Deleted` is terminal; `Terminated -> Deleted` is an
/// upgrade; `Active` may only move forward.
pub fn cascade_action_for(
    current: LifecycleState,
    required: LifecycleState,
) -> Option<CascadeAction> {
    match (current, required) {
        (LifecycleState::Active, LifecycleState::Terminated) => Some(CascadeAction::Terminate),
        (LifecycleState::Active, LifecycleState::Deleted)
        | (LifecycleState::Terminated, LifecycleState::Deleted) => Some(CascadeAction::Delete),
        _ => None,
    }
}

impl BotDirectory {
    /// Plan termination of `thread_id` and its source-owned subtree.
    ///
    /// Returns empty when the thread is unknown or not `Active` (already
    /// terminal), making repeated calls idempotent. Entries are subtree preorder
    /// with siblings sorted by plain `thread_id.as_str()`; detached tasks are not
    /// in the parent tree and therefore never affected. Active nodes produce
    /// `Terminate`; terminal nodes are skipped.
    pub fn plan_terminate(&self, thread_id: &ThreadId) -> CascadePlan {
        let Some(meta) = self.thread(thread_id) else {
            return CascadePlan::new();
        };
        if meta.status != LifecycleState::Active {
            return CascadePlan::new();
        }
        let entries = self
            .preorder_from(thread_id)
            .into_iter()
            .filter_map(|id| {
                let meta = self.thread(&id)?;
                cascade_action_for(meta.status, LifecycleState::Terminated).map(|action| {
                    CascadeEntry {
                        thread_id: id,
                        action,
                    }
                })
            })
            .collect();
        CascadePlan { entries }
    }

    /// Plan deletion of `thread_id` and its source-owned subtree.
    ///
    /// Returns empty when the thread is unknown or already `Deleted` (upgrades
    /// from `Terminated` to `Deleted` are included). Traversal is subtree preorder
    /// with siblings sorted by `thread_id.as_str()`; already-deleted descendants
    /// are skipped but still traversed. Detached tasks survive source deletion.
    pub fn plan_delete(&self, thread_id: &ThreadId) -> CascadePlan {
        let Some(meta) = self.thread(thread_id) else {
            return CascadePlan::new();
        };
        if meta.status == LifecycleState::Deleted {
            return CascadePlan::new();
        }
        CascadePlan {
            entries: self.delete_entries_for_subtree(thread_id),
        }
    }

    /// Plan Bot deletion: publish `bot.deleted` first, then delete the full forest.
    ///
    /// Returns an empty plan for an unknown or already-deleted Bot. For an active
    /// Bot the first step is `PublishBotDeleted`, followed by all roots (including
    /// detached tasks) in forest preorder, siblings sorted by `thread_id.as_str()`.
    /// Already-deleted nodes are skipped (but traversed); active and terminated
    /// nodes receive `Delete` (upgrade). Idempotent and never panics.
    pub fn plan_delete_bot(&self, bot_id: &BotId) -> BotCascadePlan {
        let known_active = self
            .bot(bot_id)
            .is_some_and(|record| record.status == BotStatus::Active);
        if !known_active {
            return BotCascadePlan {
                bot_id: bot_id.clone(),
                steps: Vec::new(),
            };
        }
        let mut steps = vec![BotCascadeStep::PublishBotDeleted {
            bot_id: bot_id.clone(),
        }];
        for root in self.roots(bot_id) {
            for entry in self.delete_entries_for_subtree(&root) {
                steps.push(BotCascadeStep::Thread(entry));
            }
        }
        BotCascadePlan {
            bot_id: bot_id.clone(),
            steps,
        }
    }

    fn delete_entries_for_subtree(&self, root: &ThreadId) -> Vec<CascadeEntry> {
        self.preorder_from(root)
            .into_iter()
            .filter_map(|id| {
                let meta = self.thread(&id)?;
                cascade_action_for(meta.status, LifecycleState::Deleted).map(|action| {
                    CascadeEntry {
                        thread_id: id,
                        action,
                    }
                })
            })
            .collect()
    }
}

/// Plan restart convergence for a persisted snapshot.
///
/// Pure and tolerant: any input produces deterministic legal plans without
/// panicking. Plans cover surviving `Active`/`Terminated` nodes that must be
/// closed before `Thread::recover`:
///
/// - A deleted Bot closes all of its threads, including detached tasks, to
///   `Deleted`.
/// - A tombstoned (`Terminated`/`Deleted`) source closes its source-owned
///   descendants: to `Deleted` for a deleted source, or `Terminate` for an active
///   descendant of a terminated source. Detached tasks are not descendants and
///   survive source tombstones.
/// - Already-final nodes (for the required target) are never included.
/// - Plans are ordered: per deleted Bot sorted by `bot_id.as_str()`, then per
///   top-most tombstoned thread sorted by `thread_id.as_str()`, then a fallback
///   plan for malformed cyclic/orphan inputs. Within a plan entries follow
///   subtree/forest preorder with siblings by `thread_id.as_str()`.
pub fn plan_restart_convergence(state: &PersistedState) -> Vec<CascadePlan> {
    let mut records: Vec<&PersistedThreadState> = Vec::new();
    let mut index: HashMap<ThreadId, usize> = HashMap::new();
    for thread in &state.threads {
        if !index.contains_key(&thread.thread_id) {
            index.insert(thread.thread_id.clone(), records.len());
            records.push(thread);
        }
    }
    let mut deleted_bots: HashSet<BotId> = HashSet::new();
    for bot in &state.bots {
        if bot.status == BotStatus::Deleted {
            deleted_bots.insert(bot.bot_id.clone());
        }
    }
    let count = records.len();
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); count];
    let mut roots_by_bot: HashMap<BotId, Vec<usize>> = HashMap::new();
    for (idx, node) in records.iter().enumerate() {
        let parent_idx = node.parent.as_ref().and_then(|parent| {
            index
                .get(parent)
                .copied()
                .filter(|&parent_idx| records[parent_idx].bot_id == node.bot_id)
        });
        match parent_idx {
            Some(parent_idx) => children[parent_idx].push(idx),
            None => roots_by_bot
                .entry(node.bot_id.clone())
                .or_default()
                .push(idx),
        }
    }
    for list in &mut children {
        list.sort_by(|&left, &right| {
            cmp_thread_id(&records[left].thread_id, &records[right].thread_id)
        });
    }
    for list in roots_by_bot.values_mut() {
        list.sort_by(|&left, &right| {
            cmp_thread_id(&records[left].thread_id, &records[right].thread_id)
        });
    }

    let mut actions: Vec<Option<CascadeAction>> = Vec::with_capacity(count);
    for node in &records {
        let mut required = node.status;
        if deleted_bots.contains(&node.bot_id) {
            required = max_status(required, LifecycleState::Deleted);
        }
        let mut seen = HashSet::new();
        let mut current = node.parent.clone();
        while let Some(parent) = current {
            if !seen.insert(parent.clone()) {
                break;
            }
            let Some(&parent_idx) = index.get(&parent) else {
                break;
            };
            if records[parent_idx].bot_id != node.bot_id {
                break;
            }
            required = max_status(required, records[parent_idx].status);
            current = records[parent_idx].parent.clone();
        }
        actions.push(cascade_action_for(node.status, required));
    }

    let mut plans = Vec::new();
    let mut emitted: HashSet<usize> = HashSet::new();

    let mut deleted_bot_ids: Vec<&BotId> = deleted_bots.iter().collect();
    deleted_bot_ids.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    for bot_id in deleted_bot_ids {
        let Some(roots) = roots_by_bot.get(bot_id) else {
            continue;
        };
        let mut entries = Vec::new();
        collect_preorder(
            roots,
            &children,
            &records,
            &actions,
            &mut emitted,
            &mut entries,
        );
        if !entries.is_empty() {
            plans.push(CascadePlan { entries });
        }
    }

    let mut triggers: Vec<usize> = (0..count)
        .filter(|&idx| {
            let node = records[idx];
            !deleted_bots.contains(&node.bot_id)
                && matches!(
                    node.status,
                    LifecycleState::Terminated | LifecycleState::Deleted
                )
                && !has_tombstone_ancestor(idx, &records, &index)
        })
        .collect();
    triggers.sort_by(|&left, &right| {
        cmp_thread_id(&records[left].thread_id, &records[right].thread_id)
    });
    for trigger in triggers {
        let mut entries = Vec::new();
        let mut visited = HashSet::new();
        let mut stack: Vec<usize> = children[trigger].iter().rev().copied().collect();
        while let Some(idx) = stack.pop() {
            if !visited.insert(idx) {
                continue;
            }
            if let Some(action) = actions[idx]
                && emitted.insert(idx)
            {
                entries.push(CascadeEntry {
                    thread_id: records[idx].thread_id.clone(),
                    action,
                });
            }
            for &child in children[idx].iter().rev() {
                stack.push(child);
            }
        }
        if !entries.is_empty() {
            plans.push(CascadePlan { entries });
        }
    }

    let mut leftovers: Vec<usize> = (0..count)
        .filter(|&idx| actions[idx].is_some() && !emitted.contains(&idx))
        .collect();
    leftovers.sort_by(|&left, &right| {
        cmp_thread_id(&records[left].thread_id, &records[right].thread_id)
    });
    if !leftovers.is_empty() {
        let entries = leftovers
            .into_iter()
            .filter_map(|idx| {
                actions[idx].map(|action| CascadeEntry {
                    thread_id: records[idx].thread_id.clone(),
                    action,
                })
            })
            .collect();
        plans.push(CascadePlan { entries });
    }
    plans
}

fn collect_preorder(
    roots: &[usize],
    children: &[Vec<usize>],
    records: &[&PersistedThreadState],
    actions: &[Option<CascadeAction>],
    emitted: &mut HashSet<usize>,
    entries: &mut Vec<CascadeEntry>,
) {
    let mut visited = HashSet::new();
    let mut stack: Vec<usize> = roots.iter().rev().copied().collect();
    while let Some(idx) = stack.pop() {
        if !visited.insert(idx) {
            continue;
        }
        if let Some(action) = actions[idx]
            && emitted.insert(idx)
        {
            entries.push(CascadeEntry {
                thread_id: records[idx].thread_id.clone(),
                action,
            });
        }
        for &child in children[idx].iter().rev() {
            stack.push(child);
        }
    }
}

fn has_tombstone_ancestor(
    idx: usize,
    records: &[&PersistedThreadState],
    index: &HashMap<ThreadId, usize>,
) -> bool {
    let mut seen = HashSet::new();
    seen.insert(idx);
    let mut current = records[idx].parent.clone();
    while let Some(parent) = current {
        let Some(&parent_idx) = index.get(&parent) else {
            return false;
        };
        if records[parent_idx].bot_id != records[idx].bot_id {
            return false;
        }
        if !seen.insert(parent_idx) {
            return false;
        }
        if records[parent_idx].status != LifecycleState::Active {
            return true;
        }
        current = records[parent_idx].parent.clone();
    }
    false
}

fn max_status(left: LifecycleState, right: LifecycleState) -> LifecycleState {
    if status_rank(left) >= status_rank(right) {
        left
    } else {
        right
    }
}

fn status_rank(status: LifecycleState) -> u8 {
    match status {
        LifecycleState::Active => 0,
        LifecycleState::Terminated => 1,
        LifecycleState::Deleted => 2,
    }
}
