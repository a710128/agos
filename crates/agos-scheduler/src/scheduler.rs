//! Pure in-memory scheduler state machine.
//!
//! Spec: docs/architecture/scheduler.md

use agos_domain::{BotId, ThreadId};
use std::collections::{BTreeMap, BTreeSet};

use crate::config::{SchedulerConfig, match_pool_index, retry_delay_ms, retry_exhausted};
use crate::error::SchedulerError;
use crate::metrics::{
    GlobalSlotMetrics, JobMetrics, PoolSlotMetrics, PriorityQueueMetrics, QueueMetrics,
    SchedulerMetrics, SlotMetrics, ThreadMetrics, WaitMetrics,
};
use crate::types::{
    BackgroundOutcome, DispatchRequest, EndedWaitCall, EnqueuedOutcome, InterruptOutcome,
    LifecycleOperation, LifecycleOutcome, ModelCompletion, ModelCompletionOutcome, Priority,
    PriorityChange, PriorityUpdateOutcome, RequestId, RetryErrorInfo, RetryFailureOutcome,
    RetryFailureReport, RetryWaitInfo, RunningRequestInfo, SlotReleaseOutcome, ThreadLifecycle,
    ThreadPhase, ThreadSnapshot, TickOutcome, ToolFinishOutcome, TurnRequest, WaitChangeOutcome,
    WaitRegistration,
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct QueueKey {
    priority: Priority,
    wake_seq: u64,
    thread_id: ThreadId,
}

impl QueueKey {
    fn new(priority: Priority, wake_seq: u64, thread_id: &ThreadId) -> Self {
        Self {
            priority,
            wake_seq,
            thread_id: thread_id.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueKind {
    Ready,
    QueuedForSlot,
}

#[derive(Debug, Clone)]
struct ScheduleEntry {
    turn: TurnRequest,
    wake_seq: u64,
    attempt_count: u32,
    timeout_attempt_count: u32,
    ready_since_ms: u64,
    queue_kind: QueueKind,
}

#[derive(Debug, Clone)]
struct RunningModelState {
    request_id: RequestId,
    turn: TurnRequest,
    wake_seq: u64,
    attempt_count: u32,
    timeout_attempt_count: u32,
}

#[derive(Debug, Clone)]
struct ToolPhaseState {
    active_tools: BTreeSet<String>,
    continuation: TurnRequest,
}

#[derive(Debug, Clone)]
struct RetryWaitState {
    turn: TurnRequest,
    wake_seq: u64,
    attempt_count: u32,
    timeout_attempt_count: u32,
    next_attempt_at_ms: u64,
    last_error: RetryErrorInfo,
}

#[derive(Debug, Clone)]
enum RunState {
    Blocked,
    Scheduled(ScheduleEntry),
    RunningModel(RunningModelState),
    Tools(ToolPhaseState),
    RetryWait(RetryWaitState),
}

#[derive(Debug, Clone)]
struct ThreadRecord {
    bot_id: BotId,
    parent_thread_id: Option<ThreadId>,
    children: BTreeSet<ThreadId>,
    base_priority: Priority,
    lifecycle: ThreadLifecycle,
    state: RunState,
    turn_finished: bool,
}

#[derive(Debug, Clone)]
struct BotRecord {
    priority: Priority,
}

#[derive(Debug, Clone, Default)]
struct WaitEdge {
    call_ids: BTreeSet<String>,
}

#[derive(Debug, Clone)]
struct InFlightRequest {
    thread_id: ThreadId,
    turn: TurnRequest,
    wake_seq: u64,
    pool_index: Option<usize>,
    effective_priority: Priority,
    cancelled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RetryQueueKey {
    next_attempt_at_ms: u64,
    wake_seq: u64,
    thread_id: ThreadId,
}

impl RetryQueueKey {
    fn new(next_attempt_at_ms: u64, wake_seq: u64, thread_id: &ThreadId) -> Self {
        Self {
            next_attempt_at_ms,
            wake_seq,
            thread_id: thread_id.clone(),
        }
    }
}

/// Pure in-memory scheduler policy state machine.
///
/// All commands mutate scheduler state synchronously and deterministically.
/// Model slots are acquired atomically for global and matched model-pool
/// limits, and returned dispatch requests act as idempotent slot leases.
#[derive(Debug, Clone)]
pub struct Scheduler {
    config: SchedulerConfig,
    bots: BTreeMap<BotId, BotRecord>,
    threads: BTreeMap<ThreadId, ThreadRecord>,
    effective_priorities: BTreeMap<ThreadId, Priority>,
    ready_queue: BTreeSet<QueueKey>,
    queued_for_slot: BTreeSet<QueueKey>,
    retry_wait_queue: BTreeSet<RetryQueueKey>,
    wait_edges: BTreeMap<(ThreadId, ThreadId), WaitEdge>,
    waiting_on: BTreeMap<ThreadId, BTreeSet<ThreadId>>,
    waiters: BTreeMap<ThreadId, ThreadId>,
    global_used: usize,
    pool_used: Vec<usize>,
    in_flight: BTreeMap<RequestId, InFlightRequest>,
    next_request_id: u64,
    next_wake_seq: u64,
    wait_total_ms: u64,
    wait_max_ms: u64,
    cancel_count: u64,
    interrupt_count: u64,
    retry_count: u64,
    admission_rejected: u64,
    jobs_running: usize,
    jobs_backgrounded: usize,
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new(SchedulerConfig::default()).expect("default scheduler config is valid")
    }
}

impl Scheduler {
    /// Construct a scheduler from a validated configuration.
    pub fn new(config: SchedulerConfig) -> Result<Self, SchedulerError> {
        config.validate()?;
        let pool_count = config.model_pools.len();
        Ok(Self {
            config,
            bots: BTreeMap::new(),
            threads: BTreeMap::new(),
            effective_priorities: BTreeMap::new(),
            ready_queue: BTreeSet::new(),
            queued_for_slot: BTreeSet::new(),
            retry_wait_queue: BTreeSet::new(),
            wait_edges: BTreeMap::new(),
            waiting_on: BTreeMap::new(),
            waiters: BTreeMap::new(),
            global_used: 0,
            pool_used: vec![0; pool_count],
            in_flight: BTreeMap::new(),
            next_request_id: 0,
            next_wake_seq: 0,
            wait_total_ms: 0,
            wait_max_ms: 0,
            cancel_count: 0,
            interrupt_count: 0,
            retry_count: 0,
            admission_rejected: 0,
            jobs_running: 0,
            jobs_backgrounded: 0,
        })
    }

    /// Return the active scheduler configuration.
    pub fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    /// Register a Bot with its priority.
    pub fn register_bot(
        &mut self,
        bot_id: BotId,
        priority: Priority,
    ) -> Result<(), SchedulerError> {
        if self.bots.contains_key(&bot_id) {
            return Err(SchedulerError::BotAlreadyExists(bot_id));
        }
        self.bots.insert(bot_id, BotRecord { priority });
        Ok(())
    }

    /// Register a root Thread that inherits its Bot's base priority.
    pub fn register_root_thread(
        &mut self,
        thread_id: ThreadId,
        bot_id: &BotId,
    ) -> Result<Priority, SchedulerError> {
        if self.threads.contains_key(&thread_id) {
            return Err(SchedulerError::ThreadAlreadyExists(thread_id));
        }
        let priority = self
            .bots
            .get(bot_id)
            .ok_or_else(|| SchedulerError::UnknownBot(bot_id.clone()))?
            .priority;
        let record = ThreadRecord {
            bot_id: bot_id.clone(),
            parent_thread_id: None,
            children: BTreeSet::new(),
            base_priority: priority,
            lifecycle: ThreadLifecycle::Active,
            state: RunState::Blocked,
            turn_finished: false,
        };
        self.effective_priorities
            .insert(thread_id.clone(), priority);
        self.threads.insert(thread_id, record);
        Ok(priority)
    }

    /// Register a Subthread owned by `parent_thread_id`.
    ///
    /// Omitting `priority` inherits the parent base priority. Supplying a
    /// priority allows the same or a lower priority (numerically greater or
    /// equal value); a numerically smaller (higher-priority) value is rejected.
    pub fn register_subthread(
        &mut self,
        thread_id: ThreadId,
        parent_thread_id: &ThreadId,
        priority: Option<Priority>,
    ) -> Result<Priority, SchedulerError> {
        if self.threads.contains_key(&thread_id) {
            return Err(SchedulerError::ThreadAlreadyExists(thread_id));
        }
        let parent = self
            .threads
            .get(parent_thread_id)
            .ok_or_else(|| SchedulerError::UnknownThread(parent_thread_id.clone()))?;
        if parent.lifecycle != ThreadLifecycle::Active {
            return Err(SchedulerError::ThreadNotActive {
                thread_id: parent_thread_id.clone(),
                lifecycle: parent.lifecycle,
            });
        }
        let parent_base = parent.base_priority;
        let bot_id = parent.bot_id.clone();
        let base_priority = match priority {
            Some(requested) => {
                if requested < parent_base {
                    return Err(SchedulerError::PriorityHigherThanParent {
                        parent_base,
                        requested,
                    });
                }
                requested
            }
            None => parent_base,
        };
        {
            let parent = self
                .threads
                .get_mut(parent_thread_id)
                .expect("parent checked above");
            parent.children.insert(thread_id.clone());
        }
        let record = ThreadRecord {
            bot_id,
            parent_thread_id: Some(parent_thread_id.clone()),
            children: BTreeSet::new(),
            base_priority,
            lifecycle: ThreadLifecycle::Active,
            state: RunState::Blocked,
            turn_finished: false,
        };
        self.effective_priorities
            .insert(thread_id.clone(), base_priority);
        self.threads.insert(thread_id, record);
        Ok(base_priority)
    }

    /// Update a Thread's base priority and recursively recompute descendants.
    pub fn set_base_priority(
        &mut self,
        thread_id: &ThreadId,
        priority: Priority,
    ) -> Result<PriorityUpdateOutcome, SchedulerError> {
        let record = self
            .threads
            .get_mut(thread_id)
            .ok_or_else(|| SchedulerError::UnknownThread(thread_id.clone()))?;
        if record.lifecycle != ThreadLifecycle::Active {
            return Err(SchedulerError::ThreadNotActive {
                thread_id: thread_id.clone(),
                lifecycle: record.lifecycle,
            });
        }
        record.base_priority = priority;
        let changes = self.recompute_effective_priorities();
        Ok(PriorityUpdateOutcome { changes })
    }

    /// Enqueue a new turn for an idle Thread.
    ///
    /// Rejects when the Thread already has an active turn, or with a
    /// retryable [`SchedulerError::QuotaExceeded`] when Ready + QueuedForSlot
    /// turns already equal `max_queued_turns`.
    pub fn enqueue_turn(
        &mut self,
        thread_id: &ThreadId,
        turn: TurnRequest,
        now_ms: u64,
    ) -> Result<EnqueuedOutcome, SchedulerError> {
        let base_priority = {
            let record = self
                .threads
                .get(thread_id)
                .ok_or_else(|| SchedulerError::UnknownThread(thread_id.clone()))?;
            if record.lifecycle != ThreadLifecycle::Active {
                return Err(SchedulerError::ThreadNotActive {
                    thread_id: thread_id.clone(),
                    lifecycle: record.lifecycle,
                });
            }
            if !matches!(record.state, RunState::Blocked) {
                return Err(SchedulerError::TurnAlreadyActive {
                    thread_id: thread_id.clone(),
                });
            }
            record.base_priority
        };
        let ready_count = self.ready_queue.len() + self.queued_for_slot.len();
        if ready_count >= self.config.max_queued_turns {
            self.admission_rejected = self.admission_rejected.saturating_add(1);
            return Err(SchedulerError::QuotaExceeded {
                max_queued_turns: self.config.max_queued_turns,
            });
        }
        let wake_seq = self.allocate_wake_seq();
        let effective_priority = self
            .effective_priorities
            .get(thread_id)
            .copied()
            .unwrap_or(base_priority);
        let entry = ScheduleEntry {
            turn,
            wake_seq,
            attempt_count: 0,
            timeout_attempt_count: 0,
            ready_since_ms: now_ms,
            queue_kind: QueueKind::Ready,
        };
        self.ready_queue
            .insert(QueueKey::new(effective_priority, wake_seq, thread_id));
        let record = self
            .threads
            .get_mut(thread_id)
            .expect("thread checked above");
        record.state = RunState::Scheduled(entry);
        record.turn_finished = false;
        Ok(EnqueuedOutcome {
            thread_id: thread_id.clone(),
            wake_seq,
            effective_priority,
        })
    }

    /// Move Ready turns to QueuedForSlot and grant all feasible model slots.
    ///
    /// Returns dispatch directives in `(effective_priority, wake_seq)` order.
    /// Each granted request atomically holds both the global permit and the
    /// matched pool permit (if any). Requests whose matched pool is full are
    /// skipped while later feasible requests can still be dispatched.
    pub fn dispatch_ready(&mut self, now_ms: u64) -> Vec<DispatchRequest> {
        let ready = std::mem::take(&mut self.ready_queue);
        for key in ready {
            let thread_id = key.thread_id.clone();
            self.queued_for_slot.insert(key);
            if let Some(record) = self.threads.get_mut(&thread_id)
                && let RunState::Scheduled(entry) = &mut record.state
            {
                entry.queue_kind = QueueKind::QueuedForSlot;
            }
        }

        let candidates: Vec<QueueKey> = self.queued_for_slot.iter().cloned().collect();
        let mut dispatches = Vec::new();
        for key in candidates {
            if !self.queued_for_slot.contains(&key) {
                continue;
            }
            let thread_id = key.thread_id.clone();
            let (base_priority, candidate) = match self.threads.get(&thread_id) {
                Some(record) if record.lifecycle == ThreadLifecycle::Active => {
                    let candidate = match &record.state {
                        RunState::Scheduled(entry) if entry.wake_seq == key.wake_seq => Some((
                            entry.turn.clone(),
                            entry.wake_seq,
                            entry.attempt_count,
                            entry.timeout_attempt_count,
                            entry.ready_since_ms,
                        )),
                        _ => None,
                    };
                    (record.base_priority, candidate)
                }
                _ => continue,
            };
            let Some((turn, wake_seq, attempt_count, timeout_attempt_count, ready_since_ms)) =
                candidate
            else {
                continue;
            };
            let pool_index = match_pool_index(&self.config.model_pools, &turn.driver, &turn.model);
            if !self.can_acquire(pool_index) {
                continue;
            }
            self.acquire_slot(pool_index);
            self.queued_for_slot.remove(&key);
            let request_id = self.allocate_request_id();
            let effective_priority = self
                .effective_priorities
                .get(&thread_id)
                .copied()
                .unwrap_or(base_priority);
            let wait_ms = now_ms.saturating_sub(ready_since_ms);
            self.wait_total_ms = self.wait_total_ms.saturating_add(wait_ms);
            if wait_ms > self.wait_max_ms {
                self.wait_max_ms = wait_ms;
            }
            let pool_name = pool_index.map(|index| self.config.model_pools[index].name.clone());
            self.in_flight.insert(
                request_id,
                InFlightRequest {
                    thread_id: thread_id.clone(),
                    turn: turn.clone(),
                    wake_seq,
                    pool_index,
                    effective_priority,
                    cancelled: false,
                },
            );
            if let Some(record) = self.threads.get_mut(&thread_id) {
                record.state = RunState::RunningModel(RunningModelState {
                    request_id,
                    turn: turn.clone(),
                    wake_seq,
                    attempt_count,
                    timeout_attempt_count,
                });
            }
            dispatches.push(DispatchRequest {
                request_id,
                thread_id,
                turn_id: turn.turn_id,
                driver: turn.driver,
                model: turn.model,
                pool_name,
                effective_priority,
                wake_seq,
                attempt: attempt_count.saturating_add(1),
            });
        }
        dispatches
    }

    /// Complete a model request successfully, releasing its slot lease.
    pub fn complete_model_success(
        &mut self,
        request_id: RequestId,
        completion: ModelCompletion,
        now_ms: u64,
    ) -> ModelCompletionOutcome {
        let Some(entry) = self.take_in_flight(request_id) else {
            return ModelCompletionOutcome::default();
        };
        if entry.cancelled {
            return ModelCompletionOutcome {
                released_slot: true,
                applied: false,
                ..ModelCompletionOutcome::default()
            };
        }
        let matches_active = self.threads.get(&entry.thread_id).is_some_and(|record| {
            record.lifecycle == ThreadLifecycle::Active
                && matches!(
                    &record.state,
                    RunState::RunningModel(running) if running.request_id == request_id
                )
        });
        if !matches_active {
            return ModelCompletionOutcome {
                released_slot: true,
                applied: false,
                ..ModelCompletionOutcome::default()
            };
        }
        match completion {
            ModelCompletion::Finished => {
                let thread_id = entry.thread_id;
                if let Some(record) = self.threads.get_mut(&thread_id) {
                    record.state = RunState::Blocked;
                    record.turn_finished = true;
                }
                let ended_wait_calls = self.finish_child_waits(&thread_id);
                ModelCompletionOutcome {
                    released_slot: true,
                    applied: true,
                    ended_wait_calls,
                    continuation_ready: false,
                }
            }
            ModelCompletion::ToolCalls {
                continuation,
                tool_calls,
            } => {
                let tool_calls: BTreeSet<String> = tool_calls.into_iter().collect();
                if let Some(record) = self.threads.get_mut(&entry.thread_id) {
                    record.state = RunState::Tools(ToolPhaseState {
                        active_tools: tool_calls,
                        continuation,
                    });
                    record.turn_finished = false;
                }
                let continuation_ready = self.maybe_finish_tool_phase(&entry.thread_id, now_ms);
                ModelCompletionOutcome {
                    released_slot: true,
                    applied: true,
                    ended_wait_calls: Vec::new(),
                    continuation_ready,
                }
            }
        }
    }

    /// Complete a model request with a non-retryable/fatal failure.
    pub fn complete_model_fatal_failure(
        &mut self,
        request_id: RequestId,
    ) -> ModelCompletionOutcome {
        let Some(entry) = self.take_in_flight(request_id) else {
            return ModelCompletionOutcome::default();
        };
        if entry.cancelled {
            return ModelCompletionOutcome {
                released_slot: true,
                applied: false,
                ..ModelCompletionOutcome::default()
            };
        }
        let matches_active = self.threads.get(&entry.thread_id).is_some_and(|record| {
            record.lifecycle == ThreadLifecycle::Active
                && matches!(
                    &record.state,
                    RunState::RunningModel(running) if running.request_id == request_id
                )
        });
        if !matches_active {
            return ModelCompletionOutcome {
                released_slot: true,
                applied: false,
                ..ModelCompletionOutcome::default()
            };
        }
        let thread_id = entry.thread_id;
        if let Some(record) = self.threads.get_mut(&thread_id) {
            record.state = RunState::Blocked;
            record.turn_finished = true;
        }
        let ended_wait_calls = self.finish_child_waits(&thread_id);
        ModelCompletionOutcome {
            released_slot: true,
            applied: true,
            ended_wait_calls,
            continuation_ready: false,
        }
    }

    /// Report a retryable model failure.
    ///
    /// Releases the model slot, records memory-only retry state, and either
    /// schedules RetryWait with deterministic backoff or ends the turn when the
    /// configured retry budget is exhausted.
    pub fn report_model_retryable_failure(
        &mut self,
        request_id: RequestId,
        report: RetryFailureReport,
        now_ms: u64,
    ) -> RetryFailureOutcome {
        let Some(entry) = self.take_in_flight(request_id) else {
            return RetryFailureOutcome::Ignored {
                released_slot: false,
            };
        };
        if entry.cancelled {
            return RetryFailureOutcome::Ignored {
                released_slot: true,
            };
        }
        let matches_active = self.threads.get(&entry.thread_id).is_some_and(|record| {
            record.lifecycle == ThreadLifecycle::Active
                && matches!(
                    &record.state,
                    RunState::RunningModel(running) if running.request_id == request_id
                )
        });
        if !matches_active {
            return RetryFailureOutcome::Ignored {
                released_slot: true,
            };
        }
        let thread_id = entry.thread_id;
        let old_state = {
            let record = self
                .threads
                .get_mut(&thread_id)
                .expect("thread checked above");
            std::mem::replace(&mut record.state, RunState::Blocked)
        };
        let RunState::RunningModel(running) = old_state else {
            return RetryFailureOutcome::Ignored {
                released_slot: true,
            };
        };
        let attempt_count = running.attempt_count.saturating_add(1);
        let timeout_attempt_count = running
            .timeout_attempt_count
            .saturating_add(u32::from(report.is_timeout));
        let last_error = report.error;
        if retry_exhausted(
            &self.config.retry,
            attempt_count,
            timeout_attempt_count,
            report.is_timeout,
        ) {
            if let Some(record) = self.threads.get_mut(&thread_id) {
                record.state = RunState::Blocked;
                record.turn_finished = true;
            }
            let ended_wait_calls = self.finish_child_waits(&thread_id);
            return RetryFailureOutcome::Exhausted {
                released_slot: true,
                attempt_count,
                last_error,
                ended_wait_calls,
            };
        }
        let delay_ms = retry_delay_ms(
            &self.config.retry,
            &running.turn.turn_id,
            attempt_count,
            report.retry_after_ms,
        );
        let next_attempt_at_ms = now_ms.saturating_add(delay_ms);
        let wake_seq = running.wake_seq;
        if let Some(record) = self.threads.get_mut(&thread_id) {
            record.state = RunState::RetryWait(RetryWaitState {
                turn: running.turn,
                wake_seq,
                attempt_count,
                timeout_attempt_count,
                next_attempt_at_ms,
                last_error,
            });
            record.turn_finished = false;
        }
        self.retry_wait_queue
            .insert(RetryQueueKey::new(next_attempt_at_ms, wake_seq, &thread_id));
        self.retry_count = self.retry_count.saturating_add(1);
        RetryFailureOutcome::Scheduled {
            released_slot: true,
            next_attempt_at_ms,
            attempt_count,
        }
    }

    /// Idempotently release a model slot lease (for cancellation/panic paths).
    ///
    /// A duplicate release is a no-op returning `released=false`. If the lease
    /// still owns an active RunningModel turn, that turn is closed as Blocked.
    pub fn release_model_slot(&mut self, request_id: RequestId) -> SlotReleaseOutcome {
        let Some(entry) = self.take_in_flight(request_id) else {
            return SlotReleaseOutcome::default();
        };
        let mut ended_wait_calls = Vec::new();
        if !entry.cancelled {
            let matches_active = self.threads.get(&entry.thread_id).is_some_and(|record| {
                record.lifecycle == ThreadLifecycle::Active
                    && matches!(
                        &record.state,
                        RunState::RunningModel(running) if running.request_id == request_id
                    )
            });
            if matches_active {
                let thread_id = entry.thread_id;
                if let Some(record) = self.threads.get_mut(&thread_id) {
                    record.state = RunState::Blocked;
                    record.turn_finished = true;
                }
                ended_wait_calls = self.finish_child_waits(&thread_id);
            }
        }
        SlotReleaseOutcome {
            released: true,
            ended_wait_calls,
        }
    }

    /// Advance the injected clock and promote all due RetryWait turns to Ready.
    pub fn tick(&mut self, now_ms: u64) -> TickOutcome {
        let due: Vec<RetryQueueKey> = self
            .retry_wait_queue
            .iter()
            .take_while(|key| key.next_attempt_at_ms <= now_ms)
            .cloned()
            .collect();
        let mut promoted = Vec::new();
        for key in due {
            self.retry_wait_queue.remove(&key);
            let thread_id = key.thread_id.clone();
            let Some(record) = self.threads.get_mut(&thread_id) else {
                continue;
            };
            if record.lifecycle != ThreadLifecycle::Active {
                continue;
            }
            let old_state = std::mem::replace(&mut record.state, RunState::Blocked);
            let RunState::RetryWait(retry) = old_state else {
                continue;
            };
            let effective_priority = self
                .effective_priorities
                .get(&thread_id)
                .copied()
                .unwrap_or(record.base_priority);
            let entry = ScheduleEntry {
                turn: retry.turn,
                wake_seq: retry.wake_seq,
                attempt_count: retry.attempt_count,
                timeout_attempt_count: retry.timeout_attempt_count,
                ready_since_ms: now_ms,
                queue_kind: QueueKind::Ready,
            };
            record.state = RunState::Scheduled(entry);
            record.turn_finished = false;
            self.ready_queue.insert(QueueKey::new(
                effective_priority,
                retry.wake_seq,
                &thread_id,
            ));
            promoted.push(thread_id);
        }
        TickOutcome { promoted }
    }

    /// Register a blocked wait call from a parent on its direct child.
    pub fn begin_child_wait(
        &mut self,
        parent_id: &ThreadId,
        child_id: &ThreadId,
        call_id: impl Into<String>,
    ) -> Result<WaitRegistration, SchedulerError> {
        let call_id = call_id.into();
        let parent = self
            .threads
            .get(parent_id)
            .ok_or_else(|| SchedulerError::UnknownThread(parent_id.clone()))?;
        if parent.lifecycle != ThreadLifecycle::Active {
            return Err(SchedulerError::ThreadNotActive {
                thread_id: parent_id.clone(),
                lifecycle: parent.lifecycle,
            });
        }
        let (child_lifecycle, child_parent, child_finished, child_base) = {
            let child = self
                .threads
                .get(child_id)
                .ok_or_else(|| SchedulerError::UnknownThread(child_id.clone()))?;
            (
                child.lifecycle,
                child.parent_thread_id.clone(),
                child.turn_finished,
                child.base_priority,
            )
        };
        if child_lifecycle != ThreadLifecycle::Active {
            return Err(SchedulerError::WaitChildNotActive {
                child: child_id.clone(),
                lifecycle: child_lifecycle,
            });
        }
        if child_parent.as_ref() != Some(parent_id) {
            return Err(SchedulerError::WaitNotDirectChild {
                parent: parent_id.clone(),
                child: child_id.clone(),
            });
        }
        if child_finished {
            return Err(SchedulerError::WaitChildAlreadyFinished {
                child: child_id.clone(),
            });
        }
        let active_tool = match &parent.state {
            RunState::Tools(tools) => tools.active_tools.contains(&call_id),
            _ => {
                return Err(SchedulerError::WaitParentNotInToolPhase {
                    parent: parent_id.clone(),
                });
            }
        };
        if !active_tool {
            return Err(SchedulerError::WaitCallNotActive {
                parent: parent_id.clone(),
                call_id,
            });
        }
        for (existing_parent, existing_child) in self.wait_edges.keys() {
            if existing_parent == parent_id {
                let edge = self
                    .wait_edges
                    .get(&(existing_parent.clone(), existing_child.clone()))
                    .expect("edge key from keys exists");
                if edge.call_ids.contains(&call_id) {
                    return Err(SchedulerError::WaitCallAlreadyRegistered {
                        parent: parent_id.clone(),
                        child: existing_child.clone(),
                        call_id,
                    });
                }
            }
        }
        if let Some(existing_waiter) = self.waiters.get(child_id)
            && existing_waiter != parent_id
        {
            return Err(SchedulerError::WaitAlreadyHasWaiter {
                child: child_id.clone(),
                waiter: existing_waiter.clone(),
            });
        }
        let edge_key = (parent_id.clone(), child_id.clone());
        let edge_created = !self.wait_edges.contains_key(&edge_key);
        if edge_created {
            self.wait_edges.insert(
                edge_key.clone(),
                WaitEdge {
                    call_ids: BTreeSet::from([call_id.clone()]),
                },
            );
            self.waiting_on
                .entry(parent_id.clone())
                .or_default()
                .insert(child_id.clone());
            self.waiters.insert(child_id.clone(), parent_id.clone());
            self.recompute_effective_priorities();
        } else if let Some(edge) = self.wait_edges.get_mut(&edge_key) {
            edge.call_ids.insert(call_id.clone());
        }
        let wait_call_ids = self
            .wait_edges
            .get(&edge_key)
            .map(|edge| edge.call_ids.iter().cloned().collect())
            .unwrap_or_default();
        let child_effective_priority = self.effective_priority(child_id).unwrap_or(child_base);
        Ok(WaitRegistration {
            parent: parent_id.clone(),
            child: child_id.clone(),
            call_id,
            edge_created,
            wait_call_ids,
            child_effective_priority,
        })
    }

    /// Remove exactly one wait call reference from an edge.
    ///
    /// This only updates wait edges and effective priorities. The wait tool
    /// call stays active in the parent's tool phase; report its terminal result
    /// through [`Self::finish_tool_call`] to obtain the continuation decision.
    pub fn end_child_wait(
        &mut self,
        parent_id: &ThreadId,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.ensure_known_thread(parent_id)?;
        self.ensure_known_thread(child_id)?;
        let key = (parent_id.clone(), child_id.clone());
        let Some(edge) = self.wait_edges.get(&key) else {
            return Ok(WaitChangeOutcome::default());
        };
        if !edge.call_ids.contains(call_id) {
            return Ok(WaitChangeOutcome::default());
        }
        let mut removed = false;
        let mut edge_removed = false;
        if let Some(edge) = self.wait_edges.get_mut(&key) {
            if edge.call_ids.remove(call_id) {
                removed = true;
            }
            if edge.call_ids.is_empty() {
                self.wait_edges.remove(&key);
                edge_removed = true;
            }
        }
        if edge_removed {
            self.remove_wait_indexes(parent_id, child_id);
            self.recompute_effective_priorities();
        }
        let remaining_wait_call_ids = self
            .wait_edges
            .get(&key)
            .map(|edge| edge.call_ids.iter().cloned().collect())
            .unwrap_or_default();
        Ok(WaitChangeOutcome {
            removed_call_ids: if removed {
                vec![call_id.to_owned()]
            } else {
                Vec::new()
            },
            edge_removed,
            remaining_wait_call_ids,
        })
    }

    /// Remove one wait call reference due to explicit `wait` tool timeout.
    ///
    /// This never cancels the child Thread and never alters its scheduling state.
    pub fn timeout_child_wait(
        &mut self,
        parent_id: &ThreadId,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.end_child_wait(parent_id, child_id, call_id)
    }

    /// `thread.background`: remove only the backgrounded foreground call's wait reference.
    ///
    /// The child Thread continues running. If other concurrent wait calls remain
    /// on the edge, the edge, WaitingChild phase, and inherited priority stay.
    /// The converted tool call is completed with a running result by reporting
    /// it through [`Self::finish_tool_call`], which returns whether the Thread
    /// is now Ready for its continuation turn.
    pub fn background_foreground_tool(
        &mut self,
        parent_id: &ThreadId,
        call_id: &str,
    ) -> Result<BackgroundOutcome, SchedulerError> {
        let parent = self
            .threads
            .get(parent_id)
            .ok_or_else(|| SchedulerError::UnknownThread(parent_id.clone()))?;
        if parent.lifecycle != ThreadLifecycle::Active {
            return Ok(BackgroundOutcome::default());
        }
        let target_key = self
            .wait_edges
            .iter()
            .find_map(|((edge_parent, edge_child), edge)| {
                (edge_parent == parent_id && edge.call_ids.contains(call_id))
                    .then(|| (edge_parent.clone(), edge_child.clone()))
            });
        let Some(key) = target_key else {
            return Ok(BackgroundOutcome::default());
        };
        let mut edge_removed = false;
        if let Some(edge) = self.wait_edges.get_mut(&key) {
            edge.call_ids.remove(call_id);
            if edge.call_ids.is_empty() {
                self.wait_edges.remove(&key);
                edge_removed = true;
            }
        }
        if edge_removed {
            self.remove_wait_indexes(&key.0, &key.1);
            self.recompute_effective_priorities();
        }
        let remaining_wait_call_ids = self
            .wait_edges
            .get(&key)
            .map(|edge| edge.call_ids.iter().cloned().collect())
            .unwrap_or_default();
        Ok(BackgroundOutcome {
            removed_call_ids: vec![call_id.to_owned()],
            edge_removed,
            remaining_wait_call_ids,
        })
    }

    /// Notify that a child Thread's turn reached a terminal state.
    ///
    /// Ends all active wait calls on the child's unique edge atomically and
    /// recursively restores the child priority. The parent's wait tool calls
    /// still need terminal [`Self::finish_tool_call`] reports to advance to the
    /// continuation model turn.
    pub fn notify_child_turn_finished(
        &mut self,
        child_id: &ThreadId,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        let child = self
            .threads
            .get_mut(child_id)
            .ok_or_else(|| SchedulerError::UnknownThread(child_id.clone()))?;
        if child.lifecycle != ThreadLifecycle::Active {
            return Ok(WaitChangeOutcome::default());
        }
        child.turn_finished = true;
        let ended = self.finish_child_waits(child_id);
        if ended.is_empty() {
            return Ok(WaitChangeOutcome::default());
        }
        let removed_call_ids = ended.into_iter().map(|call| call.call_id).collect();
        Ok(WaitChangeOutcome {
            removed_call_ids,
            edge_removed: true,
            remaining_wait_call_ids: Vec::new(),
        })
    }

    /// Finish one terminal tool call in a Thread's RunningTools/WaitingChild phase.
    ///
    /// Active wait calls are tracked in both the Thread's active tool set and a
    /// wait edge's call id set. When an active tool id is removed here and still
    /// owns a wait edge reference (timeout, background, and child completion
    /// have not already removed it), this command removes exactly that call's
    /// reference and deletes the shared edge only when it was the last reference,
    /// restoring priorities. Unknown, duplicate, or already-cancelled calls
    /// return a no-op because edge references only belong to active calls
    /// validated at wait registration and are removed by every edge cleanup.
    /// When the last active tool and wait edge are gone, the Thread returns to
    /// Ready for the stored continuation turn.
    pub fn finish_tool_call(
        &mut self,
        thread_id: &ThreadId,
        call_id: &str,
        now_ms: u64,
    ) -> Result<ToolFinishOutcome, SchedulerError> {
        let thread = self
            .threads
            .get_mut(thread_id)
            .ok_or_else(|| SchedulerError::UnknownThread(thread_id.clone()))?;
        if thread.lifecycle != ThreadLifecycle::Active {
            return Ok(ToolFinishOutcome::default());
        }
        let tool_removed = match &mut thread.state {
            RunState::Tools(tools) => tools.active_tools.remove(call_id),
            _ => false,
        };
        if !tool_removed {
            return Ok(ToolFinishOutcome::default());
        }
        // Reachable for active wait calls that still own an edge reference;
        // removes only this call id and keeps the shared edge if others remain.
        let target_key = self
            .wait_edges
            .iter()
            .find_map(|((edge_parent, edge_child), edge)| {
                (edge_parent == thread_id && edge.call_ids.contains(call_id))
                    .then(|| (edge_parent.clone(), edge_child.clone()))
            });
        let mut wait_ref_removed = false;
        if let Some(key) = target_key {
            let mut edge_emptied = false;
            if let Some(edge) = self.wait_edges.get_mut(&key) {
                if edge.call_ids.remove(call_id) {
                    wait_ref_removed = true;
                }
                edge_emptied = edge.call_ids.is_empty();
            }
            if edge_emptied {
                self.wait_edges.remove(&key);
                self.remove_wait_indexes(&key.0, &key.1);
                self.recompute_effective_priorities();
            }
        }
        let continuation_ready = self.maybe_finish_tool_phase(thread_id, now_ms);
        Ok(ToolFinishOutcome {
            tool_removed,
            wait_ref_removed,
            continuation_ready,
        })
    }

    /// Interrupt a Thread and all Active descendants.
    ///
    /// Clears queued, retrying, tool, wait, and model state; marks in-flight
    /// model leases cancelled without releasing their slots early; keeps Threads
    /// Active and Blocked; and restores external wait edges/priorities.
    pub fn interrupt(&mut self, thread_id: &ThreadId) -> Result<InterruptOutcome, SchedulerError> {
        let root = self
            .threads
            .get(thread_id)
            .ok_or_else(|| SchedulerError::UnknownThread(thread_id.clone()))?;
        if root.lifecycle != ThreadLifecycle::Active {
            return Ok(InterruptOutcome::default());
        }
        let affected_ids = self.collect_subtree(thread_id, &|record| {
            record.lifecycle == ThreadLifecycle::Active
        });
        let affected_set: BTreeSet<ThreadId> = affected_ids.iter().cloned().collect();
        let mut cancelled_turns = 0_usize;
        for affected in &affected_ids {
            if self.clear_thread_work(affected) {
                cancelled_turns += 1;
            }
        }
        let ended_wait_calls = self.detach_wait_edges(&affected_set);
        self.interrupt_count = self.interrupt_count.saturating_add(cancelled_turns as u64);
        Ok(InterruptOutcome {
            affected_thread_ids: affected_ids,
            cancelled_turns,
            ended_wait_calls,
        })
    }

    /// Force-terminate or delete a Thread and its entire subtree.
    ///
    /// Marks affected Threads tombstoned, removes all queue/retry/tool/wait
    /// state, marks in-flight leases cancelled (slots release only on actual
    /// worker return), removes all incident wait edges, and restores external
    /// waiters' priorities.
    pub fn apply_lifecycle(
        &mut self,
        thread_id: &ThreadId,
        operation: LifecycleOperation,
    ) -> Result<LifecycleOutcome, SchedulerError> {
        let root = self
            .threads
            .get(thread_id)
            .ok_or_else(|| SchedulerError::UnknownThread(thread_id.clone()))?;
        let affected_ids = match operation {
            LifecycleOperation::Terminate => {
                if root.lifecycle != ThreadLifecycle::Active {
                    return Ok(LifecycleOutcome::default());
                }
                self.collect_subtree(thread_id, &|record| {
                    record.lifecycle == ThreadLifecycle::Active
                })
            }
            LifecycleOperation::Delete => {
                if root.lifecycle == ThreadLifecycle::Deleted {
                    return Ok(LifecycleOutcome::default());
                }
                self.collect_subtree(thread_id, &|record| {
                    record.lifecycle != ThreadLifecycle::Deleted
                })
            }
        };
        let affected_set: BTreeSet<ThreadId> = affected_ids.iter().cloned().collect();
        let mut cancelled_turns = 0_usize;
        for affected in &affected_ids {
            if self.clear_thread_work(affected) {
                cancelled_turns += 1;
            }
        }
        for affected in &affected_ids {
            if let Some(record) = self.threads.get_mut(affected) {
                record.lifecycle = match operation {
                    LifecycleOperation::Terminate => ThreadLifecycle::Terminated,
                    LifecycleOperation::Delete => ThreadLifecycle::Deleted,
                };
            }
        }
        let ended_wait_calls = self.detach_wait_edges(&affected_set);
        self.cancel_count = self.cancel_count.saturating_add(cancelled_turns as u64);
        Ok(LifecycleOutcome {
            affected_thread_ids: affected_ids,
            cancelled_turns,
            ended_wait_calls,
        })
    }

    /// Delete a Bot and cascade deletion to all its not-yet-deleted Threads.
    ///
    /// Affected ids follow the persistent lifecycle cascade order: Bot forest
    /// pre-order with roots sorted by ThreadId, each node before its children,
    /// and children sorted by ThreadId.
    pub fn delete_bot(&mut self, bot_id: &BotId) -> Result<LifecycleOutcome, SchedulerError> {
        if !self.bots.contains_key(bot_id) {
            return Err(SchedulerError::UnknownBot(bot_id.clone()));
        }
        let roots: Vec<ThreadId> = self
            .threads
            .iter()
            .filter(|(_, record)| {
                &record.bot_id == bot_id
                    && record.parent_thread_id.is_none()
                    && record.lifecycle != ThreadLifecycle::Deleted
            })
            .map(|(thread_id, _)| thread_id.clone())
            .collect();
        let mut affected_ids = Vec::new();
        for root in roots {
            self.collect_subtree_rec(
                &root,
                &|record| &record.bot_id == bot_id && record.lifecycle != ThreadLifecycle::Deleted,
                &mut affected_ids,
            );
        }
        if affected_ids.is_empty() {
            return Ok(LifecycleOutcome::default());
        }
        let affected_set: BTreeSet<ThreadId> = affected_ids.iter().cloned().collect();
        let mut cancelled_turns = 0_usize;
        for affected in &affected_ids {
            if self.clear_thread_work(affected) {
                cancelled_turns += 1;
            }
        }
        for affected in &affected_ids {
            if let Some(record) = self.threads.get_mut(affected) {
                record.lifecycle = ThreadLifecycle::Deleted;
            }
        }
        let ended_wait_calls = self.detach_wait_edges(&affected_set);
        self.cancel_count = self.cancel_count.saturating_add(cancelled_turns as u64);
        Ok(LifecycleOutcome {
            affected_thread_ids: affected_ids,
            cancelled_turns,
            ended_wait_calls,
        })
    }

    /// Record one ready-queue admission rejection in deterministic metrics.
    pub fn record_admission_rejected(&mut self) {
        self.admission_rejected = self.admission_rejected.saturating_add(1);
    }

    /// Report current background job counts from the kernel Job ledger.
    pub fn report_job_counts(&mut self, running: usize, backgrounded: usize) {
        self.jobs_running = running;
        self.jobs_backgrounded = backgrounded;
    }

    /// Return a deterministic metrics snapshot projected at injected time `now_ms`.
    pub fn metrics_snapshot(&self, now_ms: u64) -> SchedulerMetrics {
        let mut ready = 0_usize;
        let mut queued_for_slot = 0_usize;
        let mut retry_wait = 0_usize;
        let mut waiting_child = 0_usize;
        let mut running_model = 0_usize;
        let mut running_tools = 0_usize;
        let mut blocked = 0_usize;
        let mut by_priority: BTreeMap<Priority, (usize, usize, usize)> = BTreeMap::new();
        let mut current_max = 0_u64;
        for (thread_id, record) in &self.threads {
            if record.lifecycle != ThreadLifecycle::Active {
                continue;
            }
            let priority = self
                .effective_priorities
                .get(thread_id)
                .copied()
                .unwrap_or(record.base_priority);
            let waiting = self
                .waiting_on
                .get(thread_id)
                .is_some_and(|children| !children.is_empty());
            if waiting {
                waiting_child += 1;
                continue;
            }
            match &record.state {
                RunState::Blocked => blocked += 1,
                RunState::RunningModel(_) => running_model += 1,
                RunState::Tools(_) => running_tools += 1,
                RunState::Scheduled(entry) => {
                    let counts = by_priority.entry(priority).or_default();
                    match entry.queue_kind {
                        QueueKind::Ready => {
                            ready += 1;
                            counts.0 += 1;
                        }
                        QueueKind::QueuedForSlot => {
                            queued_for_slot += 1;
                            counts.1 += 1;
                        }
                    }
                    let current = now_ms.saturating_sub(entry.ready_since_ms);
                    if current > current_max {
                        current_max = current;
                    }
                }
                RunState::RetryWait(_) => {
                    retry_wait += 1;
                    by_priority.entry(priority).or_default().2 += 1;
                }
            }
        }
        let by_priority = by_priority
            .into_iter()
            .filter(|(_, counts)| counts.0 > 0 || counts.1 > 0 || counts.2 > 0)
            .map(
                |(priority, (ready, queued_for_slot, retry_wait))| PriorityQueueMetrics {
                    priority,
                    ready,
                    queued_for_slot,
                    retry_wait,
                },
            )
            .collect();
        let pools = self
            .config
            .model_pools
            .iter()
            .enumerate()
            .map(|(index, pool)| PoolSlotMetrics {
                name: pool.name.clone(),
                used: self.pool_used.get(index).copied().unwrap_or(0),
                limit: pool.max_concurrent_requests,
            })
            .collect();
        SchedulerMetrics {
            queues: QueueMetrics {
                ready,
                queued_for_slot,
                retry_wait,
                waiting_child,
                by_priority,
            },
            slots: SlotMetrics {
                global: GlobalSlotMetrics {
                    used: self.global_used,
                    limit: self.config.max_concurrent_requests,
                },
                pools,
            },
            threads: ThreadMetrics {
                running_model,
                running_tools,
                waiting_child,
                blocked,
            },
            jobs: JobMetrics {
                running: self.jobs_running,
                backgrounded: self.jobs_backgrounded,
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

    /// Return current base priority of a Thread.
    pub fn base_priority(&self, thread_id: &ThreadId) -> Option<Priority> {
        self.threads
            .get(thread_id)
            .map(|record| record.base_priority)
    }

    /// Return current effective priority of a Thread.
    pub fn effective_priority(&self, thread_id: &ThreadId) -> Option<Priority> {
        self.effective_priorities.get(thread_id).copied()
    }

    /// Return lifecycle status of a Thread.
    pub fn lifecycle(&self, thread_id: &ThreadId) -> Option<ThreadLifecycle> {
        self.threads.get(thread_id).map(|record| record.lifecycle)
    }

    /// Return derived phase of an Active Thread, or `None` if tombstoned/unknown.
    pub fn phase(&self, thread_id: &ThreadId) -> Option<ThreadPhase> {
        let record = self.threads.get(thread_id)?;
        if record.lifecycle != ThreadLifecycle::Active {
            return None;
        }
        if self
            .waiting_on
            .get(thread_id)
            .is_some_and(|children| !children.is_empty())
        {
            return Some(ThreadPhase::WaitingChild);
        }
        Some(match &record.state {
            RunState::Blocked => ThreadPhase::Blocked,
            RunState::Scheduled(entry) => match entry.queue_kind {
                QueueKind::Ready => ThreadPhase::Ready,
                QueueKind::QueuedForSlot => ThreadPhase::QueuedForSlot,
            },
            RunState::RunningModel(_) => ThreadPhase::RunningModel,
            RunState::Tools(_) => ThreadPhase::RunningTools,
            RunState::RetryWait(_) => ThreadPhase::RetryWait,
        })
    }

    /// Return a point-in-time snapshot of a Thread.
    pub fn thread_snapshot(&self, thread_id: &ThreadId) -> Option<ThreadSnapshot> {
        let record = self.threads.get(thread_id)?;
        let waiting_on = self
            .waiting_on
            .get(thread_id)
            .map(|children| children.iter().cloned().collect())
            .unwrap_or_default();
        Some(ThreadSnapshot {
            thread_id: thread_id.clone(),
            bot_id: record.bot_id.clone(),
            parent_thread_id: record.parent_thread_id.clone(),
            base_priority: record.base_priority,
            effective_priority: self
                .effective_priorities
                .get(thread_id)
                .copied()
                .unwrap_or(record.base_priority),
            lifecycle: record.lifecycle,
            phase: self.phase(thread_id),
            turn_finished: record.turn_finished,
            waiting_on,
            waiter: self.waiters.get(thread_id).cloned(),
        })
    }

    /// Return the children currently waited on by `parent_id` (sorted).
    pub fn waiting_on(&self, parent_id: &ThreadId) -> Option<Vec<ThreadId>> {
        self.threads.get(parent_id)?;
        Some(
            self.waiting_on
                .get(parent_id)
                .map(|children| children.iter().cloned().collect())
                .unwrap_or_default(),
        )
    }

    /// Return the unique waiter of `child_id`, if any.
    pub fn waiters(&self, child_id: &ThreadId) -> Option<ThreadId> {
        self.waiters.get(child_id).cloned()
    }

    /// Return sorted wait call ids on the unique `(parent, child)` edge.
    pub fn wait_call_ids(&self, parent_id: &ThreadId, child_id: &ThreadId) -> Option<Vec<String>> {
        self.wait_edges
            .get(&(parent_id.clone(), child_id.clone()))
            .map(|edge| edge.call_ids.iter().cloned().collect())
    }

    /// Return the total number of active wait edges.
    pub fn wait_edge_count(&self) -> usize {
        self.wait_edges.len()
    }

    /// Return Ready queue thread ids in scheduling order.
    pub fn ready_order(&self) -> Vec<ThreadId> {
        self.ready_queue
            .iter()
            .map(|key| key.thread_id.clone())
            .collect()
    }

    /// Return QueuedForSlot thread ids in scheduling order.
    pub fn queued_for_slot_order(&self) -> Vec<ThreadId> {
        self.queued_for_slot
            .iter()
            .map(|key| key.thread_id.clone())
            .collect()
    }

    /// Return RetryWait thread ids ordered by `(next_attempt_at, wake_seq)`.
    pub fn retry_wait_order(&self) -> Vec<ThreadId> {
        self.retry_wait_queue
            .iter()
            .map(|key| key.thread_id.clone())
            .collect()
    }

    /// Return in-memory RetryWait state for a Thread.
    pub fn retry_wait_info(&self, thread_id: &ThreadId) -> Option<RetryWaitInfo> {
        let record = self.threads.get(thread_id)?;
        let RunState::RetryWait(retry) = &record.state else {
            return None;
        };
        Some(RetryWaitInfo {
            thread_id: thread_id.clone(),
            turn_id: retry.turn.turn_id.clone(),
            wake_seq: retry.wake_seq,
            effective_priority: self
                .effective_priorities
                .get(thread_id)
                .copied()
                .unwrap_or(record.base_priority),
            attempt_count: retry.attempt_count,
            timeout_attempt_count: retry.timeout_attempt_count,
            next_attempt_at_ms: retry.next_attempt_at_ms,
            last_error: retry.last_error.clone(),
        })
    }

    /// Return the earliest retry deadline for the external timer thread, if any.
    pub fn next_retry_deadline_ms(&self) -> Option<u64> {
        self.retry_wait_queue
            .iter()
            .next()
            .map(|key| key.next_attempt_at_ms)
    }

    /// Return current in-flight request lease information.
    pub fn running_request(&self, request_id: RequestId) -> Option<RunningRequestInfo> {
        let request = self.in_flight.get(&request_id)?;
        Some(RunningRequestInfo {
            request_id,
            thread_id: request.thread_id.clone(),
            turn_id: request.turn.turn_id.clone(),
            wake_seq: request.wake_seq,
            driver: request.turn.driver.clone(),
            model: request.turn.model.clone(),
            pool_name: request
                .pool_index
                .map(|index| self.config.model_pools[index].name.clone()),
            effective_priority: request.effective_priority,
            cancelled: request.cancelled,
        })
    }

    /// Number of currently held in-flight request leases (including cancelled ones).
    pub fn in_flight_count(&self) -> usize {
        self.in_flight.len()
    }

    fn allocate_wake_seq(&mut self) -> u64 {
        self.next_wake_seq = self.next_wake_seq.saturating_add(1);
        self.next_wake_seq
    }

    fn allocate_request_id(&mut self) -> RequestId {
        self.next_request_id = self.next_request_id.saturating_add(1);
        RequestId::new(self.next_request_id)
    }

    fn ensure_known_thread(&self, thread_id: &ThreadId) -> Result<(), SchedulerError> {
        if self.threads.contains_key(thread_id) {
            Ok(())
        } else {
            Err(SchedulerError::UnknownThread(thread_id.clone()))
        }
    }

    fn can_acquire(&self, pool_index: Option<usize>) -> bool {
        let global_ok = self.config.max_concurrent_requests == 0
            || self.global_used < self.config.max_concurrent_requests;
        if !global_ok {
            return false;
        }
        match pool_index {
            Some(index) => {
                let limit = self.config.model_pools[index].max_concurrent_requests;
                limit == 0 || self.pool_used[index] < limit
            }
            None => true,
        }
    }

    fn acquire_slot(&mut self, pool_index: Option<usize>) {
        self.global_used = self.global_used.saturating_add(1);
        if let Some(index) = pool_index
            && let Some(used) = self.pool_used.get_mut(index)
        {
            *used = used.saturating_add(1);
        }
    }

    fn take_in_flight(&mut self, request_id: RequestId) -> Option<InFlightRequest> {
        let entry = self.in_flight.remove(&request_id)?;
        self.global_used = self.global_used.saturating_sub(1);
        if let Some(index) = entry.pool_index
            && let Some(used) = self.pool_used.get_mut(index)
        {
            *used = used.saturating_sub(1);
        }
        Some(entry)
    }

    fn remove_wait_indexes(&mut self, parent_id: &ThreadId, child_id: &ThreadId) {
        if let Some(children) = self.waiting_on.get_mut(parent_id) {
            children.remove(child_id);
            if children.is_empty() {
                self.waiting_on.remove(parent_id);
            }
        }
        if self.waiters.get(child_id) == Some(parent_id) {
            self.waiters.remove(child_id);
        }
    }

    fn finish_child_waits(&mut self, child_id: &ThreadId) -> Vec<EndedWaitCall> {
        let Some(parent_id) = self.waiters.get(child_id).cloned() else {
            return Vec::new();
        };
        let key = (parent_id.clone(), child_id.clone());
        let Some(edge) = self.wait_edges.remove(&key) else {
            self.waiters.remove(child_id);
            return Vec::new();
        };
        self.remove_wait_indexes(&parent_id, child_id);
        let ended: Vec<EndedWaitCall> = edge
            .call_ids
            .into_iter()
            .map(|call_id| EndedWaitCall {
                parent: parent_id.clone(),
                child: child_id.clone(),
                call_id,
            })
            .collect();
        self.recompute_effective_priorities();
        ended
    }

    fn maybe_finish_tool_phase(&mut self, thread_id: &ThreadId, now_ms: u64) -> bool {
        let Some(record) = self.threads.get(thread_id) else {
            return false;
        };
        if record.lifecycle != ThreadLifecycle::Active {
            return false;
        }
        if self
            .waiting_on
            .get(thread_id)
            .is_some_and(|children| !children.is_empty())
        {
            return false;
        }
        let RunState::Tools(tools) = &record.state else {
            return false;
        };
        if !tools.active_tools.is_empty() {
            return false;
        }
        let continuation = tools.continuation.clone();
        let effective_priority = self
            .effective_priorities
            .get(thread_id)
            .copied()
            .unwrap_or(record.base_priority);
        let wake_seq = self.next_wake_seq.saturating_add(1);
        self.next_wake_seq = wake_seq;
        let entry = ScheduleEntry {
            turn: continuation,
            wake_seq,
            attempt_count: 0,
            timeout_attempt_count: 0,
            ready_since_ms: now_ms,
            queue_kind: QueueKind::Ready,
        };
        if let Some(record) = self.threads.get_mut(thread_id) {
            record.state = RunState::Scheduled(entry);
            record.turn_finished = false;
        }
        self.ready_queue
            .insert(QueueKey::new(effective_priority, wake_seq, thread_id));
        true
    }

    fn clear_thread_work(&mut self, thread_id: &ThreadId) -> bool {
        let Some(effective_priority) = self.effective_priorities.get(thread_id).copied() else {
            return false;
        };
        let Some(record) = self.threads.get_mut(thread_id) else {
            return false;
        };
        let old_state = std::mem::replace(&mut record.state, RunState::Blocked);
        let had_turn = !matches!(old_state, RunState::Blocked);
        if had_turn {
            record.turn_finished = true;
        }
        match old_state {
            RunState::Blocked | RunState::Tools(_) => {}
            RunState::Scheduled(entry) => {
                let key = QueueKey::new(effective_priority, entry.wake_seq, thread_id);
                match entry.queue_kind {
                    QueueKind::Ready => {
                        self.ready_queue.remove(&key);
                    }
                    QueueKind::QueuedForSlot => {
                        self.queued_for_slot.remove(&key);
                    }
                }
            }
            RunState::RunningModel(running) => {
                if let Some(request) = self.in_flight.get_mut(&running.request_id) {
                    request.cancelled = true;
                }
            }
            RunState::RetryWait(retry) => {
                self.retry_wait_queue.remove(&RetryQueueKey::new(
                    retry.next_attempt_at_ms,
                    retry.wake_seq,
                    thread_id,
                ));
            }
        }
        had_turn
    }

    fn detach_wait_edges(&mut self, affected: &BTreeSet<ThreadId>) -> Vec<EndedWaitCall> {
        let keys: Vec<(ThreadId, ThreadId)> = self
            .wait_edges
            .keys()
            .filter(|(parent, child)| affected.contains(parent) || affected.contains(child))
            .cloned()
            .collect();
        let mut ended = Vec::new();
        for key in keys {
            let Some(edge) = self.wait_edges.remove(&key) else {
                continue;
            };
            for call_id in edge.call_ids {
                ended.push(EndedWaitCall {
                    parent: key.0.clone(),
                    child: key.1.clone(),
                    call_id,
                });
            }
            self.remove_wait_indexes(&key.0, &key.1);
        }
        self.recompute_effective_priorities();
        ended
    }

    fn collect_subtree(
        &self,
        root: &ThreadId,
        predicate: &impl Fn(&ThreadRecord) -> bool,
    ) -> Vec<ThreadId> {
        let mut out = Vec::new();
        self.collect_subtree_rec(root, predicate, &mut out);
        out
    }

    fn collect_subtree_rec(
        &self,
        thread_id: &ThreadId,
        predicate: &impl Fn(&ThreadRecord) -> bool,
        out: &mut Vec<ThreadId>,
    ) {
        let Some(record) = self.threads.get(thread_id) else {
            return;
        };
        if !predicate(record) {
            return;
        }
        out.push(thread_id.clone());
        for child in &record.children {
            self.collect_subtree_rec(child, predicate, out);
        }
    }

    fn recompute_effective_priorities(&mut self) -> Vec<PriorityChange> {
        let mut new_values: BTreeMap<ThreadId, Priority> = BTreeMap::new();
        let ids: Vec<ThreadId> = self.threads.keys().cloned().collect();
        for id in ids {
            Self::effective_for(&id, &self.threads, &self.waiters, &mut new_values);
        }
        let mut changes = Vec::new();
        for (thread_id, record) in &self.threads {
            let previous = self
                .effective_priorities
                .get(thread_id)
                .copied()
                .unwrap_or(record.base_priority);
            let current = new_values
                .get(thread_id)
                .copied()
                .unwrap_or(record.base_priority);
            if previous != current {
                changes.push(PriorityChange {
                    thread_id: thread_id.clone(),
                    previous,
                    current,
                });
            }
        }
        self.effective_priorities = new_values;
        for change in &changes {
            self.reindex_thread_queues(&change.thread_id, change.previous, change.current);
        }
        changes
    }

    fn effective_for(
        thread_id: &ThreadId,
        threads: &BTreeMap<ThreadId, ThreadRecord>,
        waiters: &BTreeMap<ThreadId, ThreadId>,
        memo: &mut BTreeMap<ThreadId, Priority>,
    ) -> Priority {
        if let Some(value) = memo.get(thread_id) {
            return *value;
        }
        let Some(record) = threads.get(thread_id) else {
            return 255;
        };
        let mut effective = record.base_priority;
        if record.lifecycle == ThreadLifecycle::Active
            && let Some(parent_id) = &record.parent_thread_id
            && waiters.get(thread_id) == Some(parent_id)
        {
            let parent_active = threads
                .get(parent_id)
                .is_some_and(|parent| parent.lifecycle == ThreadLifecycle::Active);
            if parent_active {
                let parent_effective = Self::effective_for(parent_id, threads, waiters, memo);
                effective = effective.min(parent_effective);
            }
        }
        memo.insert(thread_id.clone(), effective);
        effective
    }

    fn reindex_thread_queues(
        &mut self,
        thread_id: &ThreadId,
        old_priority: Priority,
        new_priority: Priority,
    ) {
        enum Action {
            Scheduled(QueueKind, u64),
            Retry(u64, u64),
            RunningModel(RequestId),
            None,
        }
        let action = self
            .threads
            .get(thread_id)
            .map(|record| match &record.state {
                RunState::Scheduled(entry) => Action::Scheduled(entry.queue_kind, entry.wake_seq),
                RunState::RetryWait(retry) => {
                    Action::Retry(retry.next_attempt_at_ms, retry.wake_seq)
                }
                RunState::RunningModel(running) => Action::RunningModel(running.request_id),
                _ => Action::None,
            })
            .unwrap_or(Action::None);
        match action {
            Action::Scheduled(kind, wake_seq) => {
                let queue = match kind {
                    QueueKind::Ready => &mut self.ready_queue,
                    QueueKind::QueuedForSlot => &mut self.queued_for_slot,
                };
                queue.remove(&QueueKey::new(old_priority, wake_seq, thread_id));
                queue.insert(QueueKey::new(new_priority, wake_seq, thread_id));
            }
            Action::Retry(next_attempt_at_ms, wake_seq) => {
                let key = RetryQueueKey::new(next_attempt_at_ms, wake_seq, thread_id);
                self.retry_wait_queue.remove(&key);
                self.retry_wait_queue.insert(key);
            }
            Action::RunningModel(request_id) => {
                if let Some(request) = self.in_flight.get_mut(&request_id) {
                    request.effective_priority = new_priority;
                }
            }
            Action::None => {}
        }
    }
}
