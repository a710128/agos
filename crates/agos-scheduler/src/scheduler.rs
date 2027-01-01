//! Pure single-threaded scheduling state machine.
//!
//! Spec: docs/architecture/scheduler.md

use crate::command::{CommandOutcome, JobCounts, SchedulerCommand, SchedulerError, WakeOutcome};
use crate::config::{SchedulerConfig, model_pattern_matches};
use crate::metrics::{
    JobMetrics, PoolSlotUsage, PriorityCount, QueueMetrics, SchedulerMetrics, SlotMetrics,
    SlotUsage, ThreadMetrics, WaitMetrics,
};
use crate::phase::ThreadPhase;
use crate::sink::{DispatchDecision, SchedulerSinks};
use agos_domain::{ThreadId, ToolCallId};
use std::collections::{BTreeMap, BTreeSet};

/// In-memory retry bookkeeping for one thread.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetryInfo {
    /// Number of retry waits scheduled for the current cycle.
    pub attempt_count: u32,
    /// Last retryable error message, if any.
    pub last_error: Option<String>,
    /// Next attempt time in injected clock milliseconds, if waiting.
    pub next_attempt_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum QueueState {
    Idle,
    Ready {
        wake_seq: u64,
    },
    QueuedForSlot {
        wake_seq: u64,
        driver: String,
        model: String,
        queued_at_ms: u64,
    },
    RunningModel {
        wake_seq: u64,
        driver: String,
        model: String,
    },
    RetryWait {
        wake_seq: u64,
        next_attempt_at_ms: u64,
    },
}

#[derive(Debug, Clone)]
struct ThreadState {
    parent: Option<ThreadId>,
    base_priority: u8,
    effective_priority: u8,
    internal: bool,
    ephemeral: bool,
    queue: QueueState,
    running_tools: bool,
    last_wake_seq: Option<u64>,
    retry: RetryInfo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Allocation {
    pool: Option<usize>,
}

#[derive(Debug, Clone, Default)]
struct WaitEdge {
    call_ids: BTreeSet<ToolCallId>,
}

/// Pure policy scheduler state machine.
///
/// The scheduler owns no threads, performs no IO, and never reads a wall
/// clock. Callers submit commands through [`Scheduler::handle`] with an
/// injected `now_ms` value; scheduling decisions are emitted through the
/// injected sinks.
pub struct Scheduler {
    config: SchedulerConfig,
    sinks: SchedulerSinks,
    threads: BTreeMap<ThreadId, ThreadState>,
    ready_queue: BTreeSet<(u8, u64, ThreadId)>,
    retry_queue: BTreeSet<(u64, u64, ThreadId)>,
    wait_edges: BTreeMap<(ThreadId, ThreadId), WaitEdge>,
    allocations: BTreeMap<ThreadId, Allocation>,
    global_used: usize,
    pool_used: Vec<usize>,
    next_wake_seq: u64,
    now_ms: u64,
    jobs: JobCounts,
    wait_total_ms: u64,
    wait_max_ms: u64,
    cancel_count: u64,
    interrupt_count: u64,
    retry_count: u64,
    admission_rejected: u64,
}

impl Scheduler {
    /// Construct a scheduler with the given configuration and output sinks.
    pub fn new(config: SchedulerConfig, sinks: SchedulerSinks) -> Self {
        let pool_used = vec![0; config.pools.len()];
        Self {
            config,
            sinks,
            threads: BTreeMap::new(),
            ready_queue: BTreeSet::new(),
            retry_queue: BTreeSet::new(),
            wait_edges: BTreeMap::new(),
            allocations: BTreeMap::new(),
            global_used: 0,
            pool_used,
            next_wake_seq: 0,
            now_ms: 0,
            jobs: JobCounts::default(),
            wait_total_ms: 0,
            wait_max_ms: 0,
            cancel_count: 0,
            interrupt_count: 0,
            retry_count: 0,
            admission_rejected: 0,
        }
    }

    /// Borrow the static configuration.
    pub fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    /// Apply one command at the injected clock value `now_ms` (milliseconds).
    pub fn handle(
        &mut self,
        now_ms: u64,
        command: SchedulerCommand,
    ) -> Result<CommandOutcome, SchedulerError> {
        self.now_ms = now_ms;
        match command {
            SchedulerCommand::RegisterThread {
                thread_id,
                parent,
                base_priority,
                internal,
                ephemeral,
            } => self.register_thread(thread_id, parent, base_priority, internal, ephemeral),
            SchedulerCommand::SetBasePriority {
                thread_id,
                base_priority,
            } => self.set_base_priority(&thread_id, base_priority),
            SchedulerCommand::RequestWake { thread_id, wake } => {
                self.request_wake(&thread_id, wake)
            }
            SchedulerCommand::RequestSlot {
                thread_id,
                driver,
                model,
            } => {
                let state = self
                    .threads
                    .get_mut(&thread_id)
                    .ok_or(SchedulerError::UnknownThread)?;
                let wake_seq = match state.queue {
                    QueueState::Ready { wake_seq } => wake_seq,
                    _ => return Err(SchedulerError::NotReady),
                };
                state.queue = QueueState::QueuedForSlot {
                    wake_seq,
                    driver,
                    model,
                    queued_at_ms: now_ms,
                };
                self.try_dispatch(now_ms);
                Ok(CommandOutcome::Applied)
            }
            SchedulerCommand::SlotReleased { thread_id } => {
                if self.release_allocation(&thread_id) {
                    if let Some(state) = self.threads.get_mut(&thread_id)
                        && matches!(state.queue, QueueState::RunningModel { .. })
                    {
                        state.queue = QueueState::Idle;
                    }
                    self.try_dispatch(now_ms);
                }
                Ok(CommandOutcome::Applied)
            }
            SchedulerCommand::BeginTools { thread_id } => {
                let state = self
                    .threads
                    .get_mut(&thread_id)
                    .ok_or(SchedulerError::UnknownThread)?;
                state.running_tools = true;
                Ok(CommandOutcome::Applied)
            }
            SchedulerCommand::EndTools { thread_id } => {
                let state = self
                    .threads
                    .get_mut(&thread_id)
                    .ok_or(SchedulerError::UnknownThread)?;
                state.running_tools = false;
                Ok(CommandOutcome::Applied)
            }
            SchedulerCommand::BeginWait {
                parent,
                child,
                call_id,
            } => self.begin_wait(parent, child, call_id),
            SchedulerCommand::EndWait {
                parent,
                child,
                call_id,
            } => self.end_wait(&parent, &child, &call_id),
            SchedulerCommand::ScheduleRetry {
                thread_id,
                next_attempt_at_ms,
                error,
            } => self.schedule_retry(thread_id, next_attempt_at_ms, error),
            SchedulerCommand::RetryDue => self.apply_retry_due(now_ms),
            SchedulerCommand::ProbeAdmission { thread_id } => self.probe_admission(&thread_id),
            SchedulerCommand::ReleaseAdmission { thread_id } => self.release_admission(&thread_id),
            SchedulerCommand::Interrupt { thread_id } => self.interrupt(thread_id),
            SchedulerCommand::Cancel { thread_id } => self.cancel(thread_id),
            SchedulerCommand::UpdateJobCounts {
                running,
                backgrounded,
            } => {
                self.jobs = JobCounts {
                    running,
                    backgrounded,
                };
                Ok(CommandOutcome::Applied)
            }
        }
    }

    /// Advance the injected clock and promote due retries.
    pub fn tick(&mut self, now_ms: u64) {
        let _ = self.handle(now_ms, SchedulerCommand::RetryDue);
    }

    /// Alias for handling [`SchedulerCommand::RetryDue`] at `now_ms`.
    pub fn retry_due(&mut self, now_ms: u64) -> Result<CommandOutcome, SchedulerError> {
        self.handle(now_ms, SchedulerCommand::RetryDue)
    }

    /// Derive the scheduling phase of a registered thread.
    pub fn phase(&self, thread_id: &ThreadId) -> Option<ThreadPhase> {
        let state = self.threads.get(thread_id)?;
        Some(self.phase_of(thread_id, state))
    }

    /// Current effective priority of a registered thread.
    pub fn effective_priority(&self, thread_id: &ThreadId) -> Option<u8> {
        self.threads
            .get(thread_id)
            .map(|state| state.effective_priority)
    }

    /// Current base priority of a registered thread.
    pub fn base_priority(&self, thread_id: &ThreadId) -> Option<u8> {
        self.threads.get(thread_id).map(|state| state.base_priority)
    }

    /// Sorted call identifiers currently referencing a `(parent, child)` edge.
    pub fn wait_call_ids(&self, parent: &ThreadId, child: &ThreadId) -> Option<Vec<ToolCallId>> {
        self.wait_edges
            .get(&(parent.clone(), child.clone()))
            .map(|edge| edge.call_ids.iter().cloned().collect())
    }

    /// In-memory retry bookkeeping for a registered thread.
    pub fn retry_info(&self, thread_id: &ThreadId) -> Option<RetryInfo> {
        self.threads.get(thread_id).map(|state| state.retry.clone())
    }

    /// Earliest pending retry deadline in injected clock milliseconds.
    pub fn next_retry_deadline_ms(&self) -> Option<u64> {
        self.retry_queue.iter().next().map(|(at, _, _)| *at)
    }

    /// Build an in-memory metrics snapshot.
    pub fn metrics(&self) -> SchedulerMetrics {
        let mut ready = 0;
        let mut queued_for_slot = 0;
        let mut retry_wait = 0;
        let mut running_model = 0;
        let mut running_tools = 0;
        let mut waiting_child = 0;
        let mut blocked = 0;
        let mut internal = 0;
        let mut ephemeral = 0;
        let mut current_max = 0;

        for (thread_id, state) in &self.threads {
            match state.queue {
                QueueState::Ready { .. } => ready += 1,
                QueueState::QueuedForSlot { queued_at_ms, .. } => {
                    queued_for_slot += 1;
                    current_max = current_max.max(self.now_ms.saturating_sub(queued_at_ms));
                }
                QueueState::RetryWait { .. } => retry_wait += 1,
                QueueState::RunningModel { .. } | QueueState::Idle => {}
            }
            match self.phase_of(thread_id, state) {
                ThreadPhase::RunningModel => running_model += 1,
                ThreadPhase::RunningTools => running_tools += 1,
                ThreadPhase::WaitingChild => waiting_child += 1,
                _ => blocked += 1,
            }
            if state.internal {
                internal += 1;
            }
            if state.ephemeral {
                ephemeral += 1;
            }
        }

        let mut by_priority_map: BTreeMap<u8, usize> = BTreeMap::new();
        for (priority, _, _) in &self.ready_queue {
            *by_priority_map.entry(*priority).or_insert(0) += 1;
        }
        let by_priority = by_priority_map
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .map(|(priority, count)| PriorityCount { priority, count })
            .collect();

        SchedulerMetrics {
            queues: QueueMetrics {
                ready,
                queued_for_slot,
                retry_wait,
                waiting_child: self.wait_edges.len(),
                by_priority,
            },
            slots: SlotMetrics {
                global: SlotUsage {
                    used: self.global_used,
                    limit: self.config.global_slots,
                },
                pools: self
                    .config
                    .pools
                    .iter()
                    .zip(self.pool_used.iter())
                    .map(|(spec, used)| PoolSlotUsage {
                        driver: spec.driver.clone(),
                        model: spec.model.clone(),
                        used: *used,
                        limit: spec.limit,
                    })
                    .collect(),
            },
            threads: ThreadMetrics {
                running_model,
                running_tools,
                waiting_child,
                blocked,
                internal,
                ephemeral,
            },
            jobs: JobMetrics {
                running: self.jobs.running,
                backgrounded: self.jobs.backgrounded,
            },
            wait_ms: WaitMetrics {
                total: self.wait_total_ms,
                max: self.wait_max_ms,
                current_max,
            },
            cancel_count: self.cancel_count,
            interrupt_count: self.interrupt_count,
            retry_count: self.retry_count,
            admission_rejected: self.admission_rejected,
        }
    }

    fn register_thread(
        &mut self,
        thread_id: ThreadId,
        parent: Option<ThreadId>,
        base_priority: u8,
        internal: bool,
        ephemeral: bool,
    ) -> Result<CommandOutcome, SchedulerError> {
        if self.threads.contains_key(&thread_id) {
            return Err(SchedulerError::AlreadyRegistered);
        }
        let clamped_base = match &parent {
            Some(parent_id) => {
                let parent_state = self
                    .threads
                    .get(parent_id)
                    .ok_or(SchedulerError::InvalidParent)?;
                base_priority.max(parent_state.base_priority)
            }
            None => base_priority,
        };
        self.threads.insert(
            thread_id,
            ThreadState {
                parent,
                base_priority: clamped_base,
                effective_priority: clamped_base,
                internal,
                ephemeral,
                queue: QueueState::Idle,
                running_tools: false,
                last_wake_seq: None,
                retry: RetryInfo::default(),
            },
        );
        self.recompute_priorities();
        Ok(CommandOutcome::Applied)
    }

    fn set_base_priority(
        &mut self,
        thread_id: &ThreadId,
        base_priority: u8,
    ) -> Result<CommandOutcome, SchedulerError> {
        let parent = self
            .threads
            .get(thread_id)
            .ok_or(SchedulerError::UnknownThread)?
            .parent
            .clone();
        let clamped = match parent {
            Some(parent_id) => match self.threads.get(&parent_id) {
                Some(parent_state) => base_priority.max(parent_state.base_priority),
                None => base_priority,
            },
            None => base_priority,
        };
        if let Some(state) = self.threads.get_mut(thread_id) {
            state.base_priority = clamped;
        }
        self.recompute_priorities();
        Ok(CommandOutcome::Applied)
    }

    fn request_wake(
        &mut self,
        thread_id: &ThreadId,
        wake: bool,
    ) -> Result<CommandOutcome, SchedulerError> {
        let state = self
            .threads
            .get(thread_id)
            .ok_or(SchedulerError::UnknownThread)?;
        if !wake {
            return Ok(CommandOutcome::Wake(WakeOutcome::NotQueued));
        }
        match state.queue {
            QueueState::Ready { .. } | QueueState::QueuedForSlot { .. } => {
                return Ok(CommandOutcome::Wake(WakeOutcome::AlreadyQueued));
            }
            QueueState::RunningModel { .. } => {
                return Ok(CommandOutcome::Wake(WakeOutcome::Busy));
            }
            QueueState::Idle | QueueState::RetryWait { .. } => {}
        }
        if state.running_tools || self.has_wait_edges_as_parent(thread_id) {
            return Ok(CommandOutcome::Wake(WakeOutcome::Busy));
        }
        if self.ready_queue.len() >= self.config.max_queued_turns {
            self.admission_rejected += 1;
            return Err(SchedulerError::QuotaExceeded);
        }
        let previous = std::mem::replace(
            &mut self
                .threads
                .get_mut(thread_id)
                .ok_or(SchedulerError::UnknownThread)?
                .queue,
            QueueState::Idle,
        );
        if let QueueState::RetryWait {
            wake_seq,
            next_attempt_at_ms,
        } = previous
        {
            self.retry_queue
                .remove(&(next_attempt_at_ms, wake_seq, thread_id.clone()));
        }
        let wake_seq = self.alloc_wake_seq();
        let state = self
            .threads
            .get_mut(thread_id)
            .ok_or(SchedulerError::UnknownThread)?;
        state.last_wake_seq = Some(wake_seq);
        state.retry = RetryInfo::default();
        state.queue = QueueState::Ready { wake_seq };
        let effective_priority = state.effective_priority;
        self.ready_queue
            .insert((effective_priority, wake_seq, thread_id.clone()));
        Ok(CommandOutcome::Wake(WakeOutcome::Admitted))
    }

    fn probe_admission(&mut self, thread_id: &ThreadId) -> Result<CommandOutcome, SchedulerError> {
        let Some(state) = self.threads.get(thread_id) else {
            return Ok(CommandOutcome::Applied);
        };
        if !matches!(state.queue, QueueState::Idle | QueueState::RetryWait { .. }) {
            return Ok(CommandOutcome::Applied);
        }
        if state.running_tools || self.has_wait_edges_as_parent(thread_id) {
            return Ok(CommandOutcome::Applied);
        }
        if self.ready_queue.len() >= self.config.max_queued_turns {
            self.admission_rejected += 1;
            return Err(SchedulerError::QuotaExceeded);
        }
        Ok(CommandOutcome::Applied)
    }

    fn release_admission(
        &mut self,
        thread_id: &ThreadId,
    ) -> Result<CommandOutcome, SchedulerError> {
        let Some(state) = self.threads.get_mut(thread_id) else {
            return Ok(CommandOutcome::Applied);
        };
        if let QueueState::Ready { wake_seq } = state.queue {
            let effective_priority = state.effective_priority;
            self.ready_queue
                .remove(&(effective_priority, wake_seq, thread_id.clone()));
            if let Some(state) = self.threads.get_mut(thread_id) {
                state.queue = QueueState::Idle;
            }
        }
        Ok(CommandOutcome::Applied)
    }

    fn begin_wait(
        &mut self,
        parent: ThreadId,
        child: ThreadId,
        call_id: ToolCallId,
    ) -> Result<CommandOutcome, SchedulerError> {
        let child_state = self.threads.get(&child).ok_or(SchedulerError::NotOwner)?;
        if child_state.parent.as_ref() != Some(&parent) || !self.threads.contains_key(&parent) {
            return Err(SchedulerError::NotOwner);
        }
        let key = (parent, child);
        if let Some(edge) = self.wait_edges.get_mut(&key) {
            if !edge.call_ids.insert(call_id) {
                return Err(SchedulerError::DuplicateWaitCall);
            }
            return Ok(CommandOutcome::Applied);
        }
        let mut call_ids = BTreeSet::new();
        call_ids.insert(call_id);
        self.wait_edges.insert(key, WaitEdge { call_ids });
        self.recompute_priorities();
        Ok(CommandOutcome::Applied)
    }

    fn end_wait(
        &mut self,
        parent: &ThreadId,
        child: &ThreadId,
        call_id: &ToolCallId,
    ) -> Result<CommandOutcome, SchedulerError> {
        let key = (parent.clone(), child.clone());
        let removed_edge = {
            let edge = self
                .wait_edges
                .get_mut(&key)
                .ok_or(SchedulerError::WaitNotFound)?;
            if !edge.call_ids.remove(call_id) {
                return Err(SchedulerError::WaitNotFound);
            }
            edge.call_ids.is_empty()
        };
        if !removed_edge {
            return Ok(CommandOutcome::Applied);
        }
        self.wait_edges.remove(&key);
        self.recompute_priorities();
        if !self.has_wait_edges_as_parent(parent) && self.threads.contains_key(parent) {
            // The parent may have further tools or a new wake pending; notify
            // the kernel that the last child wait ended.
            self.sinks.wake.wake(parent.clone());
        }
        Ok(CommandOutcome::Applied)
    }

    fn schedule_retry(
        &mut self,
        thread_id: ThreadId,
        next_attempt_at_ms: u64,
        error: String,
    ) -> Result<CommandOutcome, SchedulerError> {
        let state = self
            .threads
            .get(&thread_id)
            .ok_or(SchedulerError::UnknownThread)?;
        let effective_priority = state.effective_priority;
        match state.queue.clone() {
            QueueState::RetryWait {
                wake_seq,
                next_attempt_at_ms: old_at,
            } => {
                self.retry_queue
                    .remove(&(old_at, wake_seq, thread_id.clone()));
            }
            QueueState::Ready { wake_seq } | QueueState::QueuedForSlot { wake_seq, .. } => {
                self.ready_queue
                    .remove(&(effective_priority, wake_seq, thread_id.clone()));
            }
            QueueState::Idle | QueueState::RunningModel { .. } => {}
        }
        let wake_seq = match state.last_wake_seq {
            Some(wake_seq) => wake_seq,
            None => self.alloc_wake_seq(),
        };
        let state = self
            .threads
            .get_mut(&thread_id)
            .ok_or(SchedulerError::UnknownThread)?;
        state.last_wake_seq = Some(wake_seq);
        state.running_tools = false;
        state.queue = QueueState::RetryWait {
            wake_seq,
            next_attempt_at_ms,
        };
        state.retry.attempt_count = state.retry.attempt_count.saturating_add(1);
        state.retry.last_error = Some(error);
        state.retry.next_attempt_at_ms = Some(next_attempt_at_ms);
        self.retry_queue
            .insert((next_attempt_at_ms, wake_seq, thread_id));
        self.retry_count += 1;
        Ok(CommandOutcome::Applied)
    }

    fn apply_retry_due(&mut self, now_ms: u64) -> Result<CommandOutcome, SchedulerError> {
        let due: Vec<(u64, u64, ThreadId)> = self
            .retry_queue
            .iter()
            .take_while(|(at, _, _)| *at <= now_ms)
            .cloned()
            .collect();
        for (next_at, wake_seq, thread_id) in due {
            self.retry_queue
                .remove(&(next_at, wake_seq, thread_id.clone()));
            let Some(state) = self.threads.get(&thread_id) else {
                continue;
            };
            let matches = matches!(
                state.queue,
                QueueState::RetryWait {
                    wake_seq: current_seq,
                    next_attempt_at_ms: current_at,
                } if current_seq == wake_seq && current_at == next_at
            );
            if !matches {
                continue;
            }
            let effective_priority = state.effective_priority;
            let state = self
                .threads
                .get_mut(&thread_id)
                .ok_or(SchedulerError::UnknownThread)?;
            state.queue = QueueState::Ready { wake_seq };
            state.retry.next_attempt_at_ms = None;
            self.ready_queue
                .insert((effective_priority, wake_seq, thread_id.clone()));
            self.sinks.wake.wake(thread_id);
        }
        Ok(CommandOutcome::Applied)
    }

    fn interrupt(&mut self, thread_id: ThreadId) -> Result<CommandOutcome, SchedulerError> {
        if !self.threads.contains_key(&thread_id) {
            return Ok(CommandOutcome::Applied);
        }
        self.interrupt_count += 1;
        self.clear_queue_state(&thread_id);
        let former_parents = self.cleanup_wait_edges(&thread_id);
        self.recompute_priorities();
        for parent in former_parents {
            if parent != thread_id
                && self.threads.contains_key(&parent)
                && !self.has_wait_edges_as_parent(&parent)
            {
                self.sinks.wake.wake(parent);
            }
        }
        Ok(CommandOutcome::Applied)
    }

    fn cancel(&mut self, thread_id: ThreadId) -> Result<CommandOutcome, SchedulerError> {
        if !self.threads.contains_key(&thread_id) {
            return Ok(CommandOutcome::Applied);
        }
        self.cancel_count += 1;
        self.clear_queue_state(&thread_id);
        let former_parents = self.cleanup_wait_edges(&thread_id);
        self.threads.remove(&thread_id);
        self.recompute_priorities();
        for parent in former_parents {
            if parent != thread_id
                && self.threads.contains_key(&parent)
                && !self.has_wait_edges_as_parent(&parent)
            {
                self.sinks.wake.wake(parent);
            }
        }
        Ok(CommandOutcome::Applied)
    }

    fn clear_queue_state(&mut self, thread_id: &ThreadId) {
        let Some(state) = self.threads.get_mut(thread_id) else {
            return;
        };
        state.running_tools = false;
        let effective_priority = state.effective_priority;
        let previous = std::mem::replace(&mut state.queue, QueueState::Idle);
        match previous {
            QueueState::Ready { wake_seq } | QueueState::QueuedForSlot { wake_seq, .. } => {
                self.ready_queue
                    .remove(&(effective_priority, wake_seq, thread_id.clone()));
            }
            QueueState::RetryWait {
                wake_seq,
                next_attempt_at_ms,
            } => {
                self.retry_queue
                    .remove(&(next_attempt_at_ms, wake_seq, thread_id.clone()));
                if let Some(state) = self.threads.get_mut(thread_id) {
                    state.retry = RetryInfo::default();
                }
            }
            QueueState::RunningModel { .. } => {
                // The slot allocation stays reserved until SlotReleased.
            }
            QueueState::Idle => {}
        }
    }

    fn cleanup_wait_edges(&mut self, thread_id: &ThreadId) -> BTreeSet<ThreadId> {
        let keys: Vec<(ThreadId, ThreadId)> = self
            .wait_edges
            .keys()
            .filter(|(parent, child)| parent == thread_id || child == thread_id)
            .cloned()
            .collect();
        let mut former_parents = BTreeSet::new();
        for key in keys {
            if key.1 == *thread_id {
                former_parents.insert(key.0.clone());
            }
            self.wait_edges.remove(&key);
        }
        former_parents
    }

    fn release_allocation(&mut self, thread_id: &ThreadId) -> bool {
        let Some(allocation) = self.allocations.remove(thread_id) else {
            return false;
        };
        self.global_used = self.global_used.saturating_sub(1);
        if let Some(pool_index) = allocation.pool
            && let Some(used) = self.pool_used.get_mut(pool_index)
        {
            *used = used.saturating_sub(1);
        }
        true
    }

    fn alloc_wake_seq(&mut self) -> u64 {
        self.next_wake_seq = self.next_wake_seq.wrapping_add(1);
        self.next_wake_seq
    }

    fn has_wait_edges_as_parent(&self, thread_id: &ThreadId) -> bool {
        self.wait_edges
            .keys()
            .any(|(parent, _)| parent == thread_id)
    }

    fn phase_of(&self, thread_id: &ThreadId, state: &ThreadState) -> ThreadPhase {
        if matches!(state.queue, QueueState::RunningModel { .. }) {
            return ThreadPhase::RunningModel;
        }
        if self.has_wait_edges_as_parent(thread_id) {
            return ThreadPhase::WaitingChild;
        }
        if state.running_tools {
            return ThreadPhase::RunningTools;
        }
        match state.queue {
            QueueState::Ready { .. } => ThreadPhase::Ready,
            QueueState::QueuedForSlot { .. } => ThreadPhase::QueuedForSlot,
            QueueState::RetryWait { .. } => ThreadPhase::RetryWait,
            QueueState::RunningModel { .. } => ThreadPhase::RunningModel,
            QueueState::Idle => ThreadPhase::Blocked,
        }
    }

    fn recompute_priorities(&mut self) {
        let mut memo = BTreeMap::new();
        let ids: Vec<ThreadId> = self.threads.keys().cloned().collect();
        for thread_id in ids {
            let effective = self.compute_effective(&thread_id, &mut memo);
            if let Some(state) = self.threads.get_mut(&thread_id) {
                state.effective_priority = effective;
            }
        }
        let mut ready_queue = BTreeSet::new();
        for (thread_id, state) in &self.threads {
            match &state.queue {
                QueueState::Ready { wake_seq } | QueueState::QueuedForSlot { wake_seq, .. } => {
                    ready_queue.insert((state.effective_priority, *wake_seq, thread_id.clone()));
                }
                QueueState::Idle
                | QueueState::RunningModel { .. }
                | QueueState::RetryWait { .. } => {}
            }
        }
        self.ready_queue = ready_queue;
    }

    fn compute_effective(&self, thread_id: &ThreadId, memo: &mut BTreeMap<ThreadId, u8>) -> u8 {
        if let Some(effective) = memo.get(thread_id) {
            return *effective;
        }
        let Some(state) = self.threads.get(thread_id) else {
            return 0;
        };
        let mut effective = state.base_priority;
        if let Some(parent) = &state.parent {
            let inherited = self
                .wait_edges
                .get(&(parent.clone(), thread_id.clone()))
                .is_some_and(|edge| !edge.call_ids.is_empty());
            if inherited && self.threads.contains_key(parent) {
                effective = effective.min(self.compute_effective(parent, memo));
            }
        }
        memo.insert(thread_id.clone(), effective);
        effective
    }

    fn match_pool(&self, driver: &str, model: &str) -> Option<usize> {
        self.config.pools.iter().position(|pool| {
            model_pattern_matches(&pool.driver, driver) && model_pattern_matches(&pool.model, model)
        })
    }

    fn try_dispatch(&mut self, now_ms: u64) {
        let candidates: Vec<(u8, u64, ThreadId)> = self.ready_queue.iter().cloned().collect();
        for (effective_priority, wake_seq, thread_id) in candidates {
            let Some(state) = self.threads.get(&thread_id) else {
                continue;
            };
            let (driver, model, queued_at_ms) = match &state.queue {
                QueueState::QueuedForSlot {
                    wake_seq: current_seq,
                    driver,
                    model,
                    queued_at_ms,
                } if *current_seq == wake_seq && state.effective_priority == effective_priority => {
                    (driver.clone(), model.clone(), *queued_at_ms)
                }
                _ => continue,
            };
            if state.running_tools
                || self.has_wait_edges_as_parent(&thread_id)
                || self.allocations.contains_key(&thread_id)
            {
                continue;
            }
            let pool_index = self.match_pool(&driver, &model);
            if self.config.global_slots != 0 && self.global_used >= self.config.global_slots {
                continue;
            }
            if let Some(index) = pool_index {
                let limit = self.config.pools[index].limit;
                if limit != 0 && self.pool_used[index] >= limit {
                    continue;
                }
            }
            self.ready_queue
                .remove(&(effective_priority, wake_seq, thread_id.clone()));
            if let Some(state) = self.threads.get_mut(&thread_id) {
                state.queue = QueueState::RunningModel {
                    wake_seq,
                    driver,
                    model,
                };
            }
            self.allocations
                .insert(thread_id.clone(), Allocation { pool: pool_index });
            self.global_used += 1;
            if let Some(index) = pool_index {
                self.pool_used[index] += 1;
            }
            let waited = now_ms.saturating_sub(queued_at_ms);
            self.wait_total_ms = self.wait_total_ms.saturating_add(waited);
            if waited > self.wait_max_ms {
                self.wait_max_ms = waited;
            }
            self.sinks
                .dispatch
                .dispatch(DispatchDecision::StartModel { thread_id });
        }
    }
}
