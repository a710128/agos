//! Bot lifecycle orchestration and Thread cascade execution.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/kernel.md,
//! docs/architecture/persistence.md
//!
//! All Bot/Thread ownership and cascade ordering lives here. The manager calls
//! Thread close methods through the injected host port, publishes Bot global
//! events through the observer port, and never performs I/O or retains any
//! storage/scheduler type.

use std::sync::{Arc, Mutex, PoisonError};

use agos_domain::events::TombstoneCausePayload;
use agos_domain::{Bot, BotId, ThreadId, Timestamp};
use agos_thread::CloseOperation;

use crate::bot::BotSnapshot;
use crate::cascade::{ConvergenceOutcome, LifecycleOutcome};
use crate::error::BotError;
use crate::events::{BotLifecycleEvent, BotLifecycleObserver};
use crate::ownership::{BotDirectory, ThreadOwnership};
use crate::port::BotThreadHost;
use crate::recovery::ConvergenceStep;

/// Bot lifecycle and ownership orchestration facade over injected ports.
pub struct BotManager {
    directory: Mutex<BotDirectory>,
    host: Arc<dyn BotThreadHost>,
    observer: Arc<dyn BotLifecycleObserver>,
}

impl BotManager {
    /// Construct a Bot manager with injected Thread/registration host and
    /// lifecycle event observer ports.
    pub fn new(host: Arc<dyn BotThreadHost>, observer: Arc<dyn BotLifecycleObserver>) -> Self {
        Self {
            directory: Mutex::new(BotDirectory::new()),
            host,
            observer,
        }
    }

    fn lock_directory(&self) -> std::sync::MutexGuard<'_, BotDirectory> {
        self.directory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Create an active Bot with optional priority (default 128), observe its
    /// `bot.created` event, and register it through the host port.
    pub fn create_bot(
        &self,
        bot_id: BotId,
        name: Option<String>,
        priority: Option<u8>,
        created_at: Timestamp,
    ) -> Result<Bot, BotError> {
        let bot = match priority {
            Some(priority) => Bot::with_priority(bot_id, name, priority, created_at),
            None => Bot::new(bot_id, name, created_at),
        };
        let event = BotLifecycleEvent::created(&bot);
        self.observer.observe(&event);
        self.host.register_bot(&bot).map_err(BotError::Host)?;
        self.lock_directory().insert_bot(bot.clone());
        Ok(bot)
    }

    /// Look up a Bot entity from the in-memory directory.
    pub fn get_bot(&self, bot_id: &BotId) -> Option<Bot> {
        self.lock_directory().bot(bot_id)
    }

    /// Look up a Bot snapshot (entity plus owned Thread ids).
    pub fn bot_snapshot(&self, bot_id: &BotId) -> Option<BotSnapshot> {
        self.lock_directory().bot_snapshot(bot_id)
    }

    /// Return all known Bot entities in `BotId` order.
    pub fn all_bots(&self) -> Vec<Bot> {
        self.lock_directory().all_bots()
    }

    /// Require an active Bot for creating/owning Threads or sending work.
    pub fn require_active(&self, bot_id: &BotId) -> Result<Bot, BotError> {
        match self.get_bot(bot_id) {
            Some(bot) if bot.status() == agos_domain::BotStatus::Active => Ok(bot),
            Some(_) => Err(BotError::Deleted(bot_id.clone())),
            None => Err(BotError::NotFound(bot_id.clone())),
        }
    }

    /// Whether a Bot's logical memory namespace would be accessible in M3.
    ///
    /// M2 implements only the lifecycle status gate; no memory storage or tools
    /// exist in this package yet.
    pub fn memory_namespace_accessible(&self, bot_id: &BotId) -> bool {
        self.get_bot(bot_id)
            .is_some_and(|bot| crate::memory::namespace_accessible(&bot))
    }

    /// Rebuild Bot aggregates and Thread ownership from persisted Bot/Thread
    /// records during startup recovery.
    pub fn restore_from_records(&self, bots: &[Bot], threads: &[agos_domain::Thread]) {
        let mut directory = self.lock_directory();
        for bot in bots {
            directory.insert_bot(bot.clone());
        }
        for thread in threads {
            directory.register_thread(thread);
        }
    }

    /// Register or refresh ownership for a newly created or restored Thread.
    pub fn register_thread(&self, thread: &agos_domain::Thread) {
        self.lock_directory().register_thread(thread);
    }

    /// Owned Thread identifiers for a Bot in ascending order.
    pub fn owned_thread_ids(&self, bot_id: &BotId) -> Vec<ThreadId> {
        self.lock_directory().owned_thread_ids(bot_id)
    }

    /// Ownership metadata for one Thread.
    pub fn thread_ownership(&self, thread_id: &ThreadId) -> Option<ThreadOwnership> {
        self.lock_directory().thread_ownership(thread_id)
    }

    /// Direct children of `parent_id` sorted by `ThreadId`.
    pub fn children(&self, parent_id: &ThreadId) -> Vec<ThreadId> {
        self.lock_directory().children(parent_id)
    }

    /// Subtree pre-order starting at `root_id`.
    pub fn subtree_preorder(&self, root_id: &ThreadId) -> Vec<ThreadId> {
        self.lock_directory().subtree_preorder(root_id)
    }

    /// Bot forest pre-order for `bot_id`.
    pub fn bot_forest_preorder(&self, bot_id: &BotId) -> Vec<ThreadId> {
        self.lock_directory().bot_forest_preorder(bot_id)
    }

    /// Delete a Bot: mark it deleted, observe `bot.deleted`, then cascade-delete
    /// every non-deleted Thread in deterministic Bot forest pre-order.
    pub fn delete_bot(&self, bot_id: &BotId, now: Timestamp) -> LifecycleOutcome {
        let roots = {
            let mut directory = self.lock_directory();
            let Some(bot) = directory.bot(bot_id) else {
                return LifecycleOutcome::default();
            };
            if bot.status() == agos_domain::BotStatus::Deleted {
                return LifecycleOutcome::default();
            }
            directory.insert_bot(bot.with_status(agos_domain::BotStatus::Deleted));
            directory.bot_forest_preorder(bot_id)
        };
        let event = BotLifecycleEvent::deleted(bot_id.clone(), now, None);
        self.observer.observe(&event);
        let cause = TombstoneCausePayload {
            kind: agos_domain::events::TombstoneCauseKindPayload::BotDelete,
            root_thread_id: None,
            bot_id: Some(bot_id.to_string()),
        };
        let mut affected = Vec::new();
        for root_id in roots {
            if let Some(thread) = self.host.thread(&root_id)
                && thread.status() != agos_domain::ThreadStatus::Deleted
            {
                let outcome =
                    self.close_subtree(&root_id, CloseOperation::Delete, cause.clone(), None);
                affected.extend(outcome.affected_thread_ids);
            }
        }
        self.host.unregister_bot(bot_id);
        LifecycleOutcome {
            affected_thread_ids: affected,
        }
    }

    /// Terminate a Thread subtree deterministically (no errors, idempotent).
    pub fn terminate_thread(&self, root_id: &ThreadId) -> LifecycleOutcome {
        let Some(root) = self.host.thread(root_id) else {
            return LifecycleOutcome::default();
        };
        if root.status() != agos_domain::ThreadStatus::Active {
            return LifecycleOutcome::default();
        }
        let cause = TombstoneCausePayload {
            kind: agos_domain::events::TombstoneCauseKindPayload::ThreadTerminate,
            root_thread_id: Some(root_id.to_string()),
            bot_id: None,
        };
        self.close_subtree(root_id, CloseOperation::Terminate, cause, None)
    }

    /// Delete a Thread subtree deterministically (no errors, idempotent,
    /// terminated Threads upgrade to deleted).
    pub fn delete_thread(&self, root_id: &ThreadId) -> LifecycleOutcome {
        let Some(root) = self.host.thread(root_id) else {
            return LifecycleOutcome::default();
        };
        if root.status() == agos_domain::ThreadStatus::Deleted {
            return LifecycleOutcome::default();
        }
        let cause = TombstoneCausePayload {
            kind: agos_domain::events::TombstoneCauseKindPayload::ThreadDelete,
            root_thread_id: Some(root_id.to_string()),
            bot_id: None,
        };
        self.close_subtree(root_id, CloseOperation::Delete, cause, None)
    }

    /// Query the deterministic convergence plan for active descendants under
    /// persisted tombstone owners.
    pub fn tombstone_convergence_plan(&self) -> Vec<ConvergenceStep> {
        self.lock_directory().tombstone_convergence_plan()
    }

    /// Execute the tombstone convergence plan (used during startup recovery).
    pub fn converge_tombstone_descendants(&self) -> ConvergenceOutcome {
        let plan = self.tombstone_convergence_plan();
        let planned_thread_ids = plan
            .iter()
            .map(|step| step.thread_id.clone())
            .collect::<Vec<_>>();
        let mut affected_thread_ids = Vec::new();
        for step in plan {
            let outcome = self.close_subtree(&step.thread_id, step.operation, step.cause, None);
            affected_thread_ids.extend(outcome.affected_thread_ids);
        }
        ConvergenceOutcome {
            planned_thread_ids,
            affected_thread_ids,
        }
    }

    fn close_subtree(
        &self,
        root_id: &ThreadId,
        operation: CloseOperation,
        cause: TombstoneCausePayload,
        reason: Option<String>,
    ) -> LifecycleOutcome {
        let Some(root_thread) = self.host.thread(root_id) else {
            return LifecycleOutcome::default();
        };
        let root_status = root_thread.status();
        match operation {
            CloseOperation::Terminate if root_status != agos_domain::ThreadStatus::Active => {
                return LifecycleOutcome::default();
            }
            CloseOperation::Delete if root_status == agos_domain::ThreadStatus::Deleted => {
                return LifecycleOutcome::default();
            }
            _ => {}
        }
        let subtree = self.lock_directory().subtree_preorder(root_id);
        let mut affected = Vec::new();
        for id in subtree {
            let Some(thread) = self.host.thread(&id) else {
                continue;
            };
            let status = thread.status();
            let attempt = match operation {
                CloseOperation::Terminate => status == agos_domain::ThreadStatus::Active,
                CloseOperation::Delete => status != agos_domain::ThreadStatus::Deleted,
            };
            if !attempt {
                continue;
            }
            if let Ok(outcome) = thread.close(operation, cause.clone(), reason.clone())
                && outcome.affected
            {
                affected.push(id.clone());
                let new_status = match operation {
                    CloseOperation::Terminate => agos_domain::ThreadStatus::Terminated,
                    CloseOperation::Delete => agos_domain::ThreadStatus::Deleted,
                };
                self.lock_directory().set_thread_status(&id, new_status);
            }
        }
        if !affected.is_empty() {
            self.host.threads_closed(&affected);
        }
        LifecycleOutcome {
            affected_thread_ids: affected,
        }
    }
}
