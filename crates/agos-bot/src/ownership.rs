//! In-memory Bot directory and Thread ownership tree.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md
//!
//! All ordering is deterministic and string-based on `ThreadId`: roots and
//! siblings sort ascending by `thread_id`, and parents precede children.

use std::collections::{BTreeMap, HashMap, HashSet};

use agos_domain::{Bot, BotId, BotStatus, Thread as DomainThread, ThreadId, ThreadStatus};

use crate::bot::{BotAggregate, BotSnapshot};
use crate::recovery::ConvergenceStep;

/// Ownership metadata of one Thread known to the Bot directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadOwnership {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Direct parent Thread for Subthreads; `None` for roots.
    pub parent_thread_id: Option<ThreadId>,
    /// Last known lifecycle status (authoritative updates come from restored
    /// entities and close transitions).
    pub status: ThreadStatus,
}

/// Pure in-memory Bot directory with Thread ownership tree queries.
#[derive(Debug, Default)]
pub struct BotDirectory {
    bots: BTreeMap<BotId, BotAggregate>,
    threads: HashMap<ThreadId, ThreadOwnership>,
}

impl BotDirectory {
    /// Construct an empty directory.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or update a Bot entity, preserving already-known owned Threads.
    pub fn insert_bot(&mut self, bot: Bot) {
        let bot_id = bot.id().clone();
        if let Some(aggregate) = self.bots.get_mut(&bot_id) {
            aggregate.update_bot(bot);
            return;
        }
        let owned: Vec<ThreadId> = self
            .threads
            .iter()
            .filter(|(_, ownership)| ownership.bot_id == bot_id)
            .map(|(thread_id, _)| thread_id.clone())
            .collect();
        self.bots.insert(bot_id, BotAggregate::restore(bot, owned));
    }

    /// Register or refresh Thread ownership from a domain Thread entity.
    pub fn register_thread(&mut self, thread: &DomainThread) {
        let id = thread.id().clone();
        let bot_id = thread.bot_id().clone();
        self.threads.insert(
            id.clone(),
            ThreadOwnership {
                bot_id: bot_id.clone(),
                parent_thread_id: thread.parent_thread_id().cloned(),
                status: thread.status(),
            },
        );
        if let Some(aggregate) = self.bots.get_mut(&bot_id) {
            aggregate.insert_thread(id);
        }
    }

    /// Update the cached lifecycle status of one known Thread.
    pub fn set_thread_status(&mut self, thread_id: &ThreadId, status: ThreadStatus) {
        if let Some(ownership) = self.threads.get_mut(thread_id) {
            ownership.status = status;
        }
    }

    /// Look up a Bot entity by identifier.
    pub fn bot(&self, bot_id: &BotId) -> Option<Bot> {
        self.bots
            .get(bot_id)
            .map(|aggregate| aggregate.bot().clone())
    }

    /// Look up the aggregate snapshot of one Bot.
    pub fn bot_snapshot(&self, bot_id: &BotId) -> Option<BotSnapshot> {
        self.bots.get(bot_id).map(BotAggregate::snapshot)
    }

    /// Whether a Bot exists and is still active.
    pub fn bot_is_active(&self, bot_id: &BotId) -> bool {
        self.bots
            .get(bot_id)
            .is_some_and(|aggregate| aggregate.status() == BotStatus::Active)
    }

    /// All Bot entities ordered by `BotId`.
    pub fn all_bots(&self) -> Vec<Bot> {
        self.bots
            .values()
            .map(|aggregate| aggregate.bot().clone())
            .collect()
    }

    /// Thread identifiers owned by `bot_id` in ascending order.
    pub fn owned_thread_ids(&self, bot_id: &BotId) -> Vec<ThreadId> {
        self.bots
            .get(bot_id)
            .map(BotAggregate::owned_thread_ids)
            .unwrap_or_default()
    }

    /// Ownership metadata for one Thread.
    pub fn thread_ownership(&self, thread_id: &ThreadId) -> Option<ThreadOwnership> {
        self.threads.get(thread_id).cloned()
    }

    /// Owning Bot identifier of one Thread.
    pub fn thread_bot_id(&self, thread_id: &ThreadId) -> Option<BotId> {
        self.threads.get(thread_id).map(|o| o.bot_id.clone())
    }

    /// Direct parent Thread identifier of one Thread.
    pub fn parent_thread_id(&self, thread_id: &ThreadId) -> Option<ThreadId> {
        self.threads
            .get(thread_id)
            .and_then(|o| o.parent_thread_id.clone())
    }

    /// Direct children of `parent_id` sorted ascending by `ThreadId`.
    pub fn children(&self, parent_id: &ThreadId) -> Vec<ThreadId> {
        let mut children: Vec<ThreadId> = self
            .threads
            .iter()
            .filter(|(_, ownership)| ownership.parent_thread_id.as_ref() == Some(parent_id))
            .map(|(thread_id, _)| thread_id.clone())
            .collect();
        children.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        children
    }

    /// Subtree pre-order starting at `root_id`: parent before children, same
    /// level sorted ascending by `ThreadId`.
    pub fn subtree_preorder(&self, root_id: &ThreadId) -> Vec<ThreadId> {
        let children = self.children_map();
        let mut out = Vec::new();
        visit_preorder(root_id, &children, &mut out);
        out
    }

    /// Forest pre-order for all Threads owned by `bot_id`: roots sorted
    /// ascending by `ThreadId`, parent before children, siblings sorted.
    pub fn bot_forest_preorder(&self, bot_id: &BotId) -> Vec<ThreadId> {
        let mut roots = Vec::new();
        let mut children: HashMap<ThreadId, Vec<ThreadId>> = HashMap::new();
        for (id, ownership) in &self.threads {
            if &ownership.bot_id != bot_id {
                continue;
            }
            if let Some(parent) = &ownership.parent_thread_id {
                children.entry(parent.clone()).or_default().push(id.clone());
            } else {
                roots.push(id.clone());
            }
        }
        sort_tree_lists(&mut roots, &mut children);
        let mut out = Vec::new();
        for root in roots {
            visit_preorder(&root, &children, &mut out);
        }
        out
    }

    /// Forest pre-order across every known Thread (used for recovery
    /// convergence ordering).
    pub fn all_forest_preorder(&self) -> Vec<ThreadId> {
        let by_id: HashSet<ThreadId> = self.threads.keys().cloned().collect();
        let mut roots = Vec::new();
        let mut children: HashMap<ThreadId, Vec<ThreadId>> = HashMap::new();
        for (id, ownership) in &self.threads {
            match &ownership.parent_thread_id {
                Some(parent) if by_id.contains(parent) => {
                    children.entry(parent.clone()).or_default().push(id.clone());
                }
                _ => roots.push(id.clone()),
            }
        }
        sort_tree_lists(&mut roots, &mut children);
        let mut out = Vec::new();
        for root in roots {
            visit_preorder(&root, &children, &mut out);
        }
        out
    }

    /// Compute deterministic tombstone convergence steps from persisted Bot
    /// deletion and ancestor Thread tombstone statuses.
    pub fn tombstone_convergence_plan(&self) -> Vec<ConvergenceStep> {
        use agos_domain::events::{TombstoneCauseKindPayload, TombstoneCausePayload};

        let mut required: Vec<ConvergenceStep> = Vec::new();
        for (thread_id, ownership) in &self.threads {
            if ownership.status != ThreadStatus::Active {
                continue;
            }
            let mut required_op: Option<(agos_thread::CloseOperation, TombstoneCausePayload)> =
                None;
            if self
                .bots
                .get(&ownership.bot_id)
                .is_some_and(|aggregate| aggregate.status() == BotStatus::Deleted)
            {
                required_op = Some((
                    agos_thread::CloseOperation::Delete,
                    TombstoneCausePayload {
                        kind: TombstoneCauseKindPayload::BotDelete,
                        root_thread_id: None,
                        bot_id: Some(ownership.bot_id.to_string()),
                    },
                ));
            }
            let mut ancestor = ownership.parent_thread_id.clone();
            while required_op.is_none() {
                let Some(parent_id) = ancestor else {
                    break;
                };
                let Some(parent) = self.threads.get(&parent_id) else {
                    break;
                };
                match parent.status {
                    ThreadStatus::Deleted => {
                        required_op = Some((
                            agos_thread::CloseOperation::Delete,
                            TombstoneCausePayload {
                                kind: TombstoneCauseKindPayload::ThreadDelete,
                                root_thread_id: Some(parent_id.to_string()),
                                bot_id: None,
                            },
                        ));
                        break;
                    }
                    ThreadStatus::Terminated => {
                        required_op = Some((
                            agos_thread::CloseOperation::Terminate,
                            TombstoneCausePayload {
                                kind: TombstoneCauseKindPayload::ThreadTerminate,
                                root_thread_id: Some(parent_id.to_string()),
                                bot_id: None,
                            },
                        ));
                        break;
                    }
                    ThreadStatus::Active => ancestor = parent.parent_thread_id.clone(),
                }
            }
            if let Some((operation, cause)) = required_op {
                required.push(ConvergenceStep {
                    thread_id: thread_id.clone(),
                    operation,
                    cause,
                });
            }
        }
        let order = self.all_forest_preorder();
        let position: HashMap<ThreadId, usize> = order
            .into_iter()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        required.sort_by_key(|step| position.get(&step.thread_id).copied().unwrap_or(usize::MAX));
        required
    }

    fn children_map(&self) -> HashMap<ThreadId, Vec<ThreadId>> {
        let mut children: HashMap<ThreadId, Vec<ThreadId>> = HashMap::new();
        for (id, ownership) in &self.threads {
            if let Some(parent) = &ownership.parent_thread_id {
                children.entry(parent.clone()).or_default().push(id.clone());
            }
        }
        for list in children.values_mut() {
            list.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        }
        children
    }
}

fn sort_tree_lists(roots: &mut [ThreadId], children: &mut HashMap<ThreadId, Vec<ThreadId>>) {
    roots.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    for list in children.values_mut() {
        list.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    }
}

fn visit_preorder(
    id: &ThreadId,
    children: &HashMap<ThreadId, Vec<ThreadId>>,
    out: &mut Vec<ThreadId>,
) {
    out.push(id.clone());
    if let Some(kids) = children.get(id) {
        for kid in kids {
            visit_preorder(kid, children, out);
        }
    }
}
