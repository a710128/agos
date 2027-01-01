//! In-memory fake ThreadHost/HookHost for tools tests (`test-support` only).
//!
//! Spec: docs/architecture/tools.md

use agos_domain::{
    BotId, DeterministicIdGenerator, HistoryPage, HistoryQuery, HistorySnapshot, IdGenerator,
    InboxItem, ThreadId, Timestamp, ToolCallId,
};
use agos_thread::{
    BoxedTask, DeadlineToken, ForkError, ForkOptions, ForkPoint, GateOutcome, HistoryError,
    HookHost, HostError, SpawnError, TaskOrigin, TaskSpec, ThreadCommand, ThreadHost, TimerGuard,
    TimerKey, WaitOutcome, WakeInput,
};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

/// One spawned task thread summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnedTaskInfo {
    /// Child thread id allocated by the fake host.
    pub child_thread_id: ThreadId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Requested title.
    pub title: String,
    /// Fork source when `ForkFrom`.
    pub source_thread_id: Option<ThreadId>,
}

/// Recording thread/hook host without real scheduling or storage.
pub struct FakeHost {
    state: Mutex<FakeHostState>,
    ids: Arc<dyn IdGenerator>,
    now_ms: AtomicU64,
}

#[derive(Debug, Default)]
struct FakeHostState {
    reject_waits: bool,
    rejected_children: BTreeSet<ThreadId>,
    begin_waits: Vec<(ThreadId, ThreadId, ToolCallId)>,
    end_waits: Vec<(ThreadId, ThreadId, ToolCallId)>,
    wake_items: Vec<InboxItem>,
    spawned_tasks: Vec<SpawnedTaskInfo>,
    lane_commands: usize,
    wake_requests: usize,
    slot_releases: usize,
    retry_schedules: usize,
    interrupts: Vec<ThreadId>,
    retired: Vec<ThreadId>,
    blocking_spawns: usize,
    closing: bool,
}

impl std::fmt::Debug for FakeHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("FakeHost")
            .field("begin_waits", &state.begin_waits.len())
            .field("wake_items", &state.wake_items.len())
            .field("spawned_tasks", &state.spawned_tasks.len())
            .finish()
    }
}

impl FakeHost {
    /// Construct a fake host with deterministic ids and injected clock.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(FakeHostState::default()),
            ids: Arc::new(DeterministicIdGenerator::new(1_700_000_000_000)),
            now_ms: AtomicU64::new(1_700_000_000_000),
        })
    }

    /// Set the injected time in Unix milliseconds.
    pub fn set_now_ms(&self, now_ms: u64) {
        self.now_ms.store(now_ms, Ordering::SeqCst);
    }

    /// Configure whether `begin_wait` rejects all calls.
    pub fn set_reject_waits(&self, reject: bool) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reject_waits = reject;
    }

    /// Reject waits when targeting one specific child.
    pub fn reject_child_wait(&self, child: ThreadId) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .rejected_children
            .insert(child);
    }

    /// Set whether try-spawn returns `ShuttingDown`.
    pub fn set_closing(&self, closing: bool) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closing = closing;
    }

    /// Recorded `begin_wait` calls.
    pub fn begin_waits(&self) -> Vec<(ThreadId, ThreadId, ToolCallId)> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .begin_waits
            .clone()
    }

    /// Recorded `end_wait` calls.
    pub fn end_waits(&self) -> Vec<(ThreadId, ThreadId, ToolCallId)> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .end_waits
            .clone()
    }

    /// Active wait call ids (begin minus end).
    pub fn active_wait_calls(&self) -> Vec<(ThreadId, ThreadId, ToolCallId)> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut active = state.begin_waits.clone();
        for ended in &state.end_waits {
            if let Some(index) = active.iter().position(|entry| entry == ended) {
                active.remove(index);
            }
        }
        active
    }

    /// Synthetic inbox items delivered through `HookHost::wake_thread`.
    pub fn wake_items(&self) -> Vec<InboxItem> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .wake_items
            .clone()
    }

    /// Spawned task thread summaries.
    pub fn spawned_tasks(&self) -> Vec<SpawnedTaskInfo> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawned_tasks
            .clone()
    }

    /// Interrupted thread ids.
    pub fn interrupts(&self) -> Vec<ThreadId> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .interrupts
            .clone()
    }

    /// Retired thread ids.
    pub fn retired(&self) -> Vec<ThreadId> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retired
            .clone()
    }

    /// Number of lane commands passed to `submit_lane`.
    pub fn lane_command_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lane_commands
    }

    /// Number of fire-and-forget spawns accepted.
    pub fn blocking_spawns(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .blocking_spawns
    }

    fn run_task(work: BoxedTask) {
        let _ = std::thread::Builder::new()
            .name("agos-fake-host".to_owned())
            .spawn(work);
    }
}

impl ThreadHost for FakeHost {
    fn submit_lane(&self, _thread: ThreadId, _cmd: ThreadCommand) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lane_commands += 1;
    }

    fn spawn_blocking(&self, job: BoxedTask) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .blocking_spawns += 1;
        Self::run_task(job);
    }

    fn schedule_timer(&self, key: TimerKey, _at: Instant) -> TimerGuard {
        TimerGuard::new(key)
    }

    fn request_wake(&self, _thread: ThreadId) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .wake_requests += 1;
    }

    fn slot_released(&self, _thread: ThreadId) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .slot_releases += 1;
    }

    fn begin_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) -> WaitOutcome {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.reject_waits || state.rejected_children.contains(&child) {
            return WaitOutcome::Rejected {
                reason: "wait rejected by fake host".to_owned(),
            };
        }
        state.begin_waits.push((parent, child, call));
        WaitOutcome::Attached
    }

    fn end_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .end_waits
            .push((parent, child, call));
    }

    fn schedule_retry(&self, _thread: ThreadId, _at: Instant) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retry_schedules += 1;
    }

    fn fork_from_point(
        &self,
        _point: ForkPoint,
        _opts: ForkOptions,
    ) -> Result<ThreadId, ForkError> {
        Err(ForkError::Internal(
            "fake host does not create forks".to_owned(),
        ))
    }

    fn history(&self, _q: HistoryQuery) -> Result<HistoryPage, HistoryError> {
        Err(HistoryError::NotFound)
    }

    fn ids(&self) -> &dyn IdGenerator {
        self.ids.as_ref()
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.now_ms.load(Ordering::SeqCst))
    }
}

impl HookHost for FakeHost {
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError> {
        if self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closing
        {
            return Err(HostError::Internal("fake host is closing".to_owned()));
        }
        let source_thread_id = match &spec.origin {
            TaskOrigin::ForkFrom { source } => Some(source.clone()),
            TaskOrigin::Fresh => None,
        };
        let child = self.ids.next_thread_id();
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawned_tasks
            .push(SpawnedTaskInfo {
                child_thread_id: child.clone(),
                bot_id: spec.bot_id.clone(),
                title: spec.title.clone(),
                source_thread_id,
            });
        Ok(child)
    }

    fn wake_thread(&self, _id: &ThreadId, input: WakeInput) -> Result<(), HostError> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .wake_items
            .push(input.item);
        Ok(())
    }

    fn interrupt_thread(&self, id: &ThreadId) -> Result<bool, HostError> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .interrupts
            .push(id.clone());
        Ok(true)
    }

    fn retire_thread(&self, id: &ThreadId) -> Result<(), HostError> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retired
            .push(id.clone());
        Ok(())
    }

    fn complete_turn_gate(
        &self,
        _id: &ThreadId,
        _g: &agos_domain::GateId,
        _o: GateOutcome,
    ) -> Result<(), HostError> {
        Ok(())
    }

    fn thread_history(
        &self,
        _bot: &BotId,
        _id: &ThreadId,
        _q: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError> {
        Err(HostError::NotFound)
    }

    fn background_driver(&self) -> Arc<dyn agos_model::ModelDriver> {
        Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
            Vec::new(),
        )))
    }

    fn schedule_deadline(&self, _t: DeadlineToken, _at: Timestamp) -> Result<(), HostError> {
        Ok(())
    }

    fn cancel_deadline(&self, _t: &DeadlineToken) -> Result<(), HostError> {
        Ok(())
    }

    fn spawn_blocking(&self, f: BoxedTask) -> Result<(), SpawnError> {
        if self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closing
        {
            return Err(SpawnError::ShuttingDown);
        }
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .blocking_spawns += 1;
        Self::run_task(f);
        Ok(())
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.now_ms.load(Ordering::SeqCst))
    }

    fn ids(&self) -> &dyn IdGenerator {
        self.ids.as_ref()
    }
}
