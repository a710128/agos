//! Shared test fixtures for pure scheduler policy tests.

#![allow(dead_code)]

use agos_domain::{DeterministicIdGenerator, IdGenerator, ThreadId, ToolCallId};
use agos_scheduler::{
    CommandOutcome, DispatchDecision, DispatchSink, Scheduler, SchedulerCommand, SchedulerConfig,
    SchedulerError, SchedulerMetrics, SchedulerSinks, WakeSink,
};
use std::sync::Mutex;

/// Recording dispatch sink.
#[derive(Default)]
pub struct RecordingDispatch {
    /// Decisions in emission order.
    pub decisions: Mutex<Vec<DispatchDecision>>,
}

impl DispatchSink for RecordingDispatch {
    fn dispatch(&self, decision: DispatchDecision) {
        self.decisions.lock().expect("dispatch lock").push(decision);
    }
}

/// Recording wake sink.
#[derive(Default)]
pub struct RecordingWake {
    /// Woken thread identifiers in emission order.
    pub wakes: Mutex<Vec<ThreadId>>,
}

impl WakeSink for RecordingWake {
    fn wake(&self, thread_id: ThreadId) {
        self.wakes.lock().expect("wake lock").push(thread_id);
    }
}

/// Test harness owning a scheduler and its recording sinks.
pub struct Harness {
    /// Pure scheduler under test.
    pub scheduler: Scheduler,
    /// Shared recording dispatch sink.
    pub dispatch: std::sync::Arc<RecordingDispatch>,
    /// Shared recording wake sink.
    pub wake: std::sync::Arc<RecordingWake>,
    ids: DeterministicIdGenerator,
}

impl Harness {
    /// Construct a harness with the given configuration.
    pub fn new(config: SchedulerConfig) -> Self {
        let dispatch = std::sync::Arc::new(RecordingDispatch::default());
        let wake = std::sync::Arc::new(RecordingWake::default());
        let scheduler = Scheduler::new(config, SchedulerSinks::new(dispatch.clone(), wake.clone()));
        Self {
            scheduler,
            dispatch,
            wake,
            ids: DeterministicIdGenerator::new(1_700_000_000_000),
        }
    }

    /// Allocate a fresh thread identifier.
    pub fn thread(&self) -> ThreadId {
        self.ids.next_thread_id()
    }

    /// Allocate a fresh tool call identifier.
    pub fn call(&self) -> ToolCallId {
        self.ids.next_tool_call_id()
    }

    /// Submit a command with an injected clock value.
    pub fn handle(
        &mut self,
        now_ms: u64,
        command: SchedulerCommand,
    ) -> Result<CommandOutcome, SchedulerError> {
        self.scheduler.handle(now_ms, command)
    }

    /// Register a root thread.
    pub fn register_root(&mut self, thread: &ThreadId, base_priority: u8) {
        self.handle(
            0,
            SchedulerCommand::RegisterThread {
                thread_id: thread.clone(),
                parent: None,
                base_priority,
                internal: false,
                ephemeral: false,
            },
        )
        .expect("register root");
    }

    /// Register a root thread with explicit metrics flags.
    pub fn register_flagged(
        &mut self,
        thread: &ThreadId,
        base_priority: u8,
        internal: bool,
        ephemeral: bool,
    ) {
        self.handle(
            0,
            SchedulerCommand::RegisterThread {
                thread_id: thread.clone(),
                parent: None,
                base_priority,
                internal,
                ephemeral,
            },
        )
        .expect("register flagged root");
    }

    /// Register a child thread owned by `parent`.
    pub fn register_child(&mut self, parent: &ThreadId, child: &ThreadId, base_priority: u8) {
        self.handle(
            0,
            SchedulerCommand::RegisterThread {
                thread_id: child.clone(),
                parent: Some(parent.clone()),
                base_priority,
                internal: false,
                ephemeral: false,
            },
        )
        .expect("register child");
    }

    /// Admit a wake for a thread and expect it to be applied.
    pub fn wake(&mut self, now_ms: u64, thread: &ThreadId) -> CommandOutcome {
        self.handle(
            now_ms,
            SchedulerCommand::RequestWake {
                thread_id: thread.clone(),
                wake: true,
            },
        )
        .expect("request wake")
    }

    /// Admit a wake then request a model slot for the thread.
    pub fn wake_and_request_slot(
        &mut self,
        now_ms: u64,
        thread: &ThreadId,
        driver: &str,
        model: &str,
    ) {
        self.wake(now_ms, thread);
        self.handle(
            now_ms,
            SchedulerCommand::RequestSlot {
                thread_id: thread.clone(),
                driver: driver.to_owned(),
                model: model.to_owned(),
            },
        )
        .expect("request slot");
    }

    /// Record that the model worker returned for a thread.
    pub fn slot_released(&mut self, now_ms: u64, thread: &ThreadId) {
        self.handle(
            now_ms,
            SchedulerCommand::SlotReleased {
                thread_id: thread.clone(),
            },
        )
        .expect("slot released");
    }

    /// Dispatched thread identifiers in order.
    pub fn dispatched(&self) -> Vec<ThreadId> {
        self.dispatch
            .decisions
            .lock()
            .expect("dispatch lock")
            .iter()
            .map(|decision| match decision {
                DispatchDecision::StartModel { thread_id } => thread_id.clone(),
            })
            .collect()
    }

    /// Woken thread identifiers in order.
    pub fn wakes(&self) -> Vec<ThreadId> {
        self.wake.wakes.lock().expect("wake lock").clone()
    }

    /// Clear recorded decisions and wakes.
    pub fn clear_sinks(&mut self) {
        self.dispatch
            .decisions
            .lock()
            .expect("dispatch lock")
            .clear();
        self.wake.wakes.lock().expect("wake lock").clear();
    }

    /// Metrics snapshot.
    pub fn metrics(&self) -> SchedulerMetrics {
        self.scheduler.metrics()
    }
}

/// Build a single-pool configuration.
pub fn pool_config(global_slots: usize, pools: Vec<(&str, &str, usize)>) -> SchedulerConfig {
    SchedulerConfig {
        global_slots,
        pools: pools
            .into_iter()
            .map(|(driver, model, limit)| agos_scheduler::ModelPoolSpec::new(driver, model, limit))
            .collect(),
        max_queued_turns: agos_scheduler::DEFAULT_MAX_QUEUED_TURNS,
    }
}
