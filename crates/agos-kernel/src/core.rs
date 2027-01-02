//! Shared kernel core state behind ports, facade, and port implementations.
//!
//! Spec: docs/architecture/kernel.md

use crate::error::KernelError;
use crate::plugins::PluginState;
use crate::ports::{KernelHooks, RuntimeHostConfig};
use agos_bot::{BotDirectory, BotRecord};
use agos_domain::{
    BotId, BotPluginRegistration, IdGenerator, SubscriptionId, ThreadEventBatch, ThreadId,
    Timestamp,
};
use agos_model::ModelDriver;
use agos_runtime_host::{ExecutionPool, HostClock, SchedulerHost, TimerService, TimerToken};
use agos_scheduler::{
    CommandOutcome, DispatchDecision, DispatchSink, Scheduler, SchedulerCommand, SchedulerMetrics,
    SchedulerSinks, WakeSink,
};
use agos_storage::{Storage, StorageEnqueueHandle, StorageError};
use agos_thread::{
    ContextHook, DeadlineToken, ExtensionRuntime, LifecycleObserver, PreResponseGate, Thread,
    ThreadCommand, ThreadHooks, TimerKey,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

struct BotLifecycleState {
    owner: Option<std::thread::ThreadId>,
    depth: usize,
}

/// Short-lived per-Bot admission/gate lock. Reentrancy only supports nested
/// same-thread commit helpers; callers must never hold it while waiting on a
/// lane or invoking plugin hooks that may call controlled host actions.
pub(crate) struct BotLifecycleLock {
    state: Mutex<BotLifecycleState>,
    cv: Condvar,
}

pub(crate) struct BotLifecycleGuard<'a> {
    lock: &'a BotLifecycleLock,
}

impl BotLifecycleLock {
    fn new() -> Self {
        Self {
            state: Mutex::new(BotLifecycleState {
                owner: None,
                depth: 0,
            }),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn lock(
        &self,
    ) -> Result<BotLifecycleGuard<'_>, std::sync::PoisonError<BotLifecycleGuard<'_>>> {
        let current = std::thread::current().id();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            match state.owner {
                Some(owner) if owner == current => {
                    state.depth += 1;
                    return Ok(BotLifecycleGuard { lock: self });
                }
                Some(_) => {
                    state = self
                        .cv
                        .wait(state)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
                None => {
                    state.owner = Some(current);
                    state.depth = 1;
                    return Ok(BotLifecycleGuard { lock: self });
                }
            }
        }
    }
}

impl Drop for BotLifecycleGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .lock
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.depth = state.depth.saturating_sub(1);
        if state.depth == 0 {
            state.owner = None;
            self.lock.cv.notify_all();
        }
    }
}

/// Per-Bot admin serialization lock with deterministic waiter diagnostics.
pub(crate) struct BotAdminLock {
    mutex: Mutex<()>,
    waiters: AtomicUsize,
}

pub(crate) struct BotAdminGuard<'a> {
    _guard: std::sync::MutexGuard<'a, ()>,
}

impl BotAdminLock {
    fn new() -> Self {
        Self {
            mutex: Mutex::new(()),
            waiters: AtomicUsize::new(0),
        }
    }

    pub(crate) fn lock(&self) -> BotAdminGuard<'_> {
        match self.mutex.try_lock() {
            Ok(guard) => BotAdminGuard { _guard: guard },
            Err(std::sync::TryLockError::Poisoned(poisoned)) => BotAdminGuard {
                _guard: poisoned.into_inner(),
            },
            Err(std::sync::TryLockError::WouldBlock) => {
                self.waiters.fetch_add(1, Ordering::SeqCst);
                let guard = self
                    .mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                self.waiters.fetch_sub(1, Ordering::SeqCst);
                BotAdminGuard { _guard: guard }
            }
        }
    }

    pub(crate) fn waiters(&self) -> usize {
        self.waiters.load(Ordering::SeqCst)
    }
}

pub(crate) struct RuntimeHost {
    pub(crate) pool: Arc<ExecutionPool>,
    pub(crate) timer: Arc<TimerService>,
    pub(crate) scheduler: SchedulerHost,
}

pub(crate) struct Core {
    pub(crate) storage: Mutex<Option<Storage>>,
    pub(crate) enqueue: StorageEnqueueHandle,
    pub(crate) ids: Arc<dyn IdGenerator>,
    pub(crate) clock: Arc<dyn HostClock>,
    pub(crate) main_driver: Arc<dyn ModelDriver>,
    pub(crate) background_driver: Mutex<Arc<dyn ModelDriver>>,
    pub(crate) runtime_config: RuntimeHostConfig,
    pub(crate) runtime: OnceLock<RuntimeHost>,
    pub(crate) threads: Mutex<BTreeMap<ThreadId, Arc<Thread>>>,
    pub(crate) directory: Mutex<BotDirectory>,
    pub(crate) bots: Mutex<BTreeMap<BotId, BotRecord>>,
    pub(crate) thread_hooks: Mutex<Option<ThreadHooks>>,
    pub(crate) plugin_state: Mutex<PluginState>,
    /// Per-Bot admin serialization lock: create/register/unregister/delete.
    /// Hot-path admission uses `bot_locks`; admin ops never hold `bot_locks`
    /// while waiting for a lane or invoking plugin lifecycle callbacks.
    pub(crate) bot_admin_locks: Mutex<BTreeMap<BotId, Arc<BotAdminLock>>>,
    /// Per-Bot short-lived admission/gate lock (never held across lane waits).
    pub(crate) bot_locks: Mutex<BTreeMap<BotId, Arc<BotLifecycleLock>>>,
    pub(crate) plugin_data_root: OnceLock<std::path::PathBuf>,
    pub(crate) default_plugins: Mutex<Vec<BotPluginRegistration>>,
    pub(crate) lifecycle_hooks: Mutex<Vec<Arc<dyn LifecycleObserver>>>,
    pub(crate) context_hooks: Mutex<Vec<Arc<dyn ContextHook>>>,
    pub(crate) pre_response_gates: Mutex<Vec<Arc<dyn PreResponseGate>>>,
    pub(crate) extension_runtimes: Mutex<Vec<Arc<dyn ExtensionRuntime>>>,
    pub(crate) tool_diagnostics: Arc<Mutex<Vec<String>>>,
    pub(crate) enqueue_error: Arc<Mutex<Option<StorageError>>>,
    pub(crate) subscriptions: Mutex<BTreeMap<ThreadId, Vec<SubscriptionId>>>,
    pub(crate) deadlines: Mutex<BTreeMap<DeadlineToken, (ThreadId, TimerToken)>>,
    pub(crate) extension_timers: Mutex<BTreeMap<TimerKey, TimerToken>>,
    pub(crate) next_extension_timer: AtomicU64,
    pub(crate) restored_roots: Mutex<BTreeSet<ThreadId>>,
    pub(crate) accepting: AtomicBool,
    pub(crate) shutting_down: AtomicBool,
    pub(crate) recovery_done: AtomicBool,
    pub(crate) self_ref: OnceLock<Weak<Core>>,
}

pub(crate) struct StorageSubscriber {
    enqueue: StorageEnqueueHandle,
    errors: Arc<Mutex<Option<StorageError>>>,
}

impl StorageSubscriber {
    pub(crate) fn new(
        enqueue: StorageEnqueueHandle,
        errors: Arc<Mutex<Option<StorageError>>>,
    ) -> Self {
        Self { enqueue, errors }
    }
}

impl agos_domain::ThreadSubscriber for StorageSubscriber {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        if batch.is_pure_volatile() {
            return;
        }
        if let Err(error) = self.enqueue.enqueue_thread(batch.clone()) {
            let mut slot = self
                .errors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if slot.is_none() {
                *slot = Some(error);
            }
        }
    }
}

struct LaneDispatchSink {
    core: Weak<Core>,
}

impl DispatchSink for LaneDispatchSink {
    fn dispatch(&self, decision: DispatchDecision) {
        match decision {
            DispatchDecision::StartModel { thread_id } => {
                let Some(core) = self.core.upgrade() else {
                    return;
                };
                if let Some(thread) = core.registry_get(&thread_id) {
                    let serial = thread.slot_request_serial();
                    core.submit_lane(thread_id, ThreadCommand::SlotGranted { serial });
                } else {
                    // The thread disappeared between grant and dispatch: release the
                    // allocation asynchronously so the scheduler loop never re-enters.
                    if let Some(runtime) = core.runtime.get() {
                        let release_core = Arc::clone(&core);
                        let target = thread_id.clone();
                        runtime.pool.spawn(move || {
                            release_core.scheduler_submit_lossy(SchedulerCommand::SlotReleased {
                                thread_id: target,
                            });
                        });
                    }
                }
            }
        }
    }
}

struct LaneWakeSink {
    core: Weak<Core>,
}

impl WakeSink for LaneWakeSink {
    fn wake(&self, thread_id: ThreadId) {
        if let Some(core) = self.core.upgrade() {
            core.submit_lane(thread_id, ThreadCommand::RetryDue);
        }
    }
}

impl Core {
    pub(crate) fn new(
        storage: Storage,
        main_driver: Arc<dyn ModelDriver>,
        clock: Arc<dyn HostClock>,
        ids: Arc<dyn IdGenerator>,
        runtime_config: RuntimeHostConfig,
    ) -> Arc<Self> {
        let enqueue = storage.enqueue_handle();
        let core = Arc::new(Self {
            storage: Mutex::new(Some(storage)),
            enqueue,
            ids,
            clock,
            background_driver: Mutex::new(Arc::clone(&main_driver)),
            main_driver,
            runtime_config,
            runtime: OnceLock::new(),
            threads: Mutex::new(BTreeMap::new()),
            directory: Mutex::new(BotDirectory::new()),
            bots: Mutex::new(BTreeMap::new()),
            thread_hooks: Mutex::new(None),
            plugin_state: Mutex::new(PluginState::default()),
            bot_admin_locks: Mutex::new(BTreeMap::new()),
            bot_locks: Mutex::new(BTreeMap::new()),
            plugin_data_root: OnceLock::new(),
            default_plugins: Mutex::new(Vec::new()),
            lifecycle_hooks: Mutex::new(Vec::new()),
            context_hooks: Mutex::new(Vec::new()),
            pre_response_gates: Mutex::new(Vec::new()),
            extension_runtimes: Mutex::new(Vec::new()),
            tool_diagnostics: Arc::new(Mutex::new(Vec::new())),
            enqueue_error: Arc::new(Mutex::new(None)),
            subscriptions: Mutex::new(BTreeMap::new()),
            deadlines: Mutex::new(BTreeMap::new()),
            extension_timers: Mutex::new(BTreeMap::new()),
            next_extension_timer: AtomicU64::new(0),
            restored_roots: Mutex::new(BTreeSet::new()),
            accepting: AtomicBool::new(true),
            shutting_down: AtomicBool::new(false),
            recovery_done: AtomicBool::new(false),
            self_ref: OnceLock::new(),
        });
        let _ = core.self_ref.set(Arc::downgrade(&core));
        core
    }

    pub(crate) fn arc(&self) -> Arc<Core> {
        self.self_ref
            .get()
            .and_then(Weak::upgrade)
            .expect("kernel core still alive")
    }

    pub(crate) fn ids(&self) -> &dyn IdGenerator {
        self.ids.as_ref()
    }

    pub(crate) fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.clock.now_ms())
    }

    pub(crate) fn background_driver(&self) -> Arc<dyn ModelDriver> {
        self.background_driver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_background_driver(&self, driver: Arc<dyn ModelDriver>) {
        *self
            .background_driver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = driver;
    }

    pub(crate) fn with_storage<T>(
        &self,
        f: impl FnOnce(&Storage) -> Result<T, StorageError>,
    ) -> Result<T, KernelError> {
        let guard = self
            .storage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let storage = guard.as_ref().ok_or(KernelError::ShuttingDown)?;
        f(storage).map_err(KernelError::Storage)
    }

    pub(crate) fn bot_lifecycle_lock(&self, bot_id: &BotId) -> Arc<BotLifecycleLock> {
        self.bot_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(bot_id.clone())
            .or_insert_with(|| Arc::new(BotLifecycleLock::new()))
            .clone()
    }

    pub(crate) fn bot_admin_lock(&self, bot_id: &BotId) -> Arc<BotAdminLock> {
        self.bot_admin_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(bot_id.clone())
            .or_insert_with(|| Arc::new(BotAdminLock::new()))
            .clone()
    }

    pub(crate) fn bot_admin_waiters(&self, bot_id: &BotId) -> usize {
        self.bot_admin_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(bot_id)
            .map_or(0, |lock| lock.waiters())
    }

    pub(crate) fn bot_generation(&self, bot_id: &BotId) -> u64 {
        self.plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bots
            .get(bot_id)
            .map(|set| set.generation)
            .unwrap_or(0)
    }

    pub(crate) fn ensure_accepting(&self) -> Result<(), KernelError> {
        if self.shutting_down.load(Ordering::SeqCst) || !self.accepting.load(Ordering::SeqCst) {
            return Err(KernelError::ShuttingDown);
        }
        Ok(())
    }

    pub(crate) fn ensure_recovered(&self) -> Result<(), KernelError> {
        self.ensure_accepting()?;
        if !self.recovery_done.load(Ordering::SeqCst) {
            return Err(KernelError::NotRecovered);
        }
        Ok(())
    }

    pub(crate) fn thread_hooks(&self) -> ThreadHooks {
        self.thread_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap_or_default()
    }

    pub(crate) fn lifecycle_hooks(&self) -> Vec<Arc<dyn LifecycleObserver>> {
        self.lifecycle_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn extension_runtimes(&self) -> Vec<Arc<dyn ExtensionRuntime>> {
        self.extension_runtimes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn install_hooks(self: &Arc<Self>, hooks: KernelHooks) {
        let KernelHooks {
            context_hooks,
            tool_hooks,
            lifecycle_hooks,
            pre_response_gates,
            extension_runtimes,
        } = hooks;
        let composite = Arc::new(crate::tools::CompositeToolSource::new(
            tool_hooks,
            Arc::clone(&self.tool_diagnostics),
        ));
        let thread_hooks = ThreadHooks {
            context_hooks: context_hooks.clone(),
            tool_sources: vec![composite as Arc<dyn agos_thread::ToolSource>],
            lifecycle_observers: lifecycle_hooks.clone(),
            pre_response_gates: pre_response_gates.clone(),
            plugin_runtime: Some(Arc::clone(self) as Arc<dyn agos_thread::ThreadPluginRuntime>),
        };
        *self
            .thread_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(thread_hooks);
        *self
            .context_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = context_hooks;
        *self
            .lifecycle_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = lifecycle_hooks;
        *self
            .pre_response_gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = pre_response_gates;
        *self
            .extension_runtimes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = extension_runtimes;
    }

    pub(crate) fn start_runtime(self: &Arc<Self>) -> Result<(), KernelError> {
        let pool = match self.runtime_config.pool_queue_capacity {
            Some(capacity) => {
                ExecutionPool::with_queue_capacity(self.runtime_config.pool_workers, capacity)
            }
            None => ExecutionPool::new(self.runtime_config.pool_workers),
        };
        let pool = Arc::new(pool);
        let timer = Arc::new(TimerService::new(
            Arc::clone(&self.clock),
            Arc::clone(&pool),
        ));
        let sinks = SchedulerSinks::new(
            Arc::new(LaneDispatchSink {
                core: Arc::downgrade(self),
            }),
            Arc::new(LaneWakeSink {
                core: Arc::downgrade(self),
            }),
        );
        let scheduler = Scheduler::new(self.runtime_config.scheduler.clone(), sinks);
        let scheduler_host =
            SchedulerHost::start(scheduler, Arc::clone(&self.clock), timer.clone());
        self.runtime
            .set(RuntimeHost {
                pool,
                timer,
                scheduler: scheduler_host,
            })
            .map_err(|_| KernelError::Invalid("runtime host already started".to_owned()))
    }

    fn clear_hooks(&self) {
        *self
            .thread_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.lifecycle_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.context_hooks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.pre_response_gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.extension_runtimes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    pub(crate) fn scheduler_submit(
        &self,
        command: SchedulerCommand,
    ) -> Result<CommandOutcome, KernelError> {
        let Some(runtime) = self.runtime.get() else {
            return Ok(CommandOutcome::Applied);
        };
        runtime
            .scheduler
            .submit(command)
            .map_err(|error| match error {
                agos_runtime_host::HostError::Closed => KernelError::ShuttingDown,
                agos_runtime_host::HostError::Scheduler(
                    agos_scheduler::SchedulerError::QuotaExceeded,
                ) => KernelError::QuotaExceeded,
                agos_runtime_host::HostError::Scheduler(error) => {
                    KernelError::Scheduler(error.to_string())
                }
            })
    }

    pub(crate) fn scheduler_submit_lossy(&self, command: SchedulerCommand) {
        let _ = self.scheduler_submit(command);
    }

    pub(crate) fn scheduler_metrics(&self) -> Result<SchedulerMetrics, KernelError> {
        self.sync_extension_work_counts();
        let Some(runtime) = self.runtime.get() else {
            return Ok(Scheduler::new(
                self.runtime_config.scheduler.clone(),
                SchedulerSinks::new(
                    Arc::new(LaneDispatchSink { core: Weak::new() }),
                    Arc::new(LaneWakeSink { core: Weak::new() }),
                ),
            )
            .metrics());
        };
        runtime
            .scheduler
            .metrics()
            .map_err(|error| KernelError::Scheduler(error.to_string()))
    }

    pub(crate) fn submit_lane(&self, thread_id: ThreadId, command: ThreadCommand) {
        if let Some(thread) = self.registry_get(&thread_id) {
            thread.submit_command(command);
        }
    }

    pub(crate) fn registry_get(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread_id)
            .cloned()
    }

    pub(crate) fn registry_insert(&self, thread: Arc<Thread>) {
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(thread.id().clone(), thread);
    }

    pub(crate) fn registry_remove(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(thread_id)
    }

    pub(crate) fn registry_ids(&self) -> Vec<ThreadId> {
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn registry_threads(&self) -> Vec<Arc<Thread>> {
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    pub(crate) fn thread_meta(&self, thread_id: &ThreadId) -> Option<agos_bot::ThreadMeta> {
        self.directory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thread(thread_id)
            .cloned()
    }

    pub(crate) fn bot_record(&self, bot_id: &BotId) -> Option<BotRecord> {
        self.bots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(bot_id)
            .cloned()
    }

    pub(crate) fn bot_deleted(&self, bot_id: &BotId) -> bool {
        self.bot_record(bot_id)
            .is_some_and(|record| record.is_deleted())
    }

    pub(crate) fn attach_storage_subscriber(&self, thread: &Thread) -> SubscriptionId {
        thread.subscribe(Arc::new(StorageSubscriber::new(
            self.enqueue.clone(),
            Arc::clone(&self.enqueue_error),
        )))
    }

    pub(crate) fn take_enqueue_error(&self) -> Option<StorageError> {
        self.enqueue_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    pub(crate) fn sync_extension_work_counts(&self) {
        let runtimes = self.extension_runtimes();
        let mut running = 0usize;
        let mut backgrounded = 0usize;
        for runtime in runtimes {
            let counts = runtime.work_counts();
            running = running.saturating_add(counts.running_jobs);
            backgrounded = backgrounded.saturating_add(counts.backgrounded_jobs);
        }
        let plugin_counts = self.plugin_work_counts();
        running = running.saturating_add(plugin_counts.running_jobs);
        backgrounded = backgrounded.saturating_add(plugin_counts.backgrounded_jobs);
        self.scheduler_submit_lossy(SchedulerCommand::UpdateJobCounts {
            running,
            backgrounded,
        });
    }

    pub(crate) fn track_subscription(&self, thread_id: &ThreadId, id: SubscriptionId) {
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(thread_id.clone())
            .or_default()
            .push(id);
    }

    pub(crate) fn untrack_subscription(&self, thread_id: &ThreadId, id: &SubscriptionId) -> bool {
        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(ids) = guard.get_mut(thread_id) else {
            return false;
        };
        let before = ids.len();
        ids.retain(|existing| existing != id);
        let removed = ids.len() != before;
        if ids.is_empty() {
            guard.remove(thread_id);
        }
        removed
    }

    pub(crate) fn take_subscriptions(&self, thread_id: &ThreadId) -> Vec<SubscriptionId> {
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(thread_id)
            .unwrap_or_default()
    }

    pub(crate) fn has_pre_response_gates(&self) -> bool {
        if !self
            .pre_response_gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
        {
            return true;
        }
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.registry.factories().iter().any(|factory| {
            factory
                .manifest()
                .capabilities
                .contains(&agos_plugin::Capability::PreResponseGate)
        })
    }

    /// Preflight admission for one wake=true send that would create a new turn.
    ///
    /// Without pre-response gates, reserve the Ready entry atomically via
    /// RequestWake so concurrent sends cannot oversubscribe quota; with gates,
    /// only probe without creating a queue entry so gate-pending keeps ready=0.
    pub(crate) fn ensure_send_admission(&self, thread_id: &ThreadId) -> Result<bool, KernelError> {
        if self.has_pre_response_gates() {
            self.scheduler_submit(SchedulerCommand::ProbeAdmission {
                thread_id: thread_id.clone(),
            })?;
            Ok(false)
        } else {
            let outcome = self.scheduler_submit(SchedulerCommand::RequestWake {
                thread_id: thread_id.clone(),
                wake: true,
            })?;
            Ok(matches!(
                outcome,
                agos_scheduler::CommandOutcome::Wake(agos_scheduler::WakeOutcome::Admitted)
            ))
        }
    }

    pub(crate) fn release_send_admission(&self, thread_id: &ThreadId) {
        let _ = self.scheduler_submit(SchedulerCommand::ReleaseAdmission {
            thread_id: thread_id.clone(),
        });
    }

    pub(crate) fn wake_scheduler_for(&self, thread_id: &ThreadId) {
        let (driver, model) = match self.registry_get(thread_id) {
            Some(thread) => (
                thread.driver_name().to_owned(),
                thread.model_name().to_owned(),
            ),
            None => (
                self.main_driver.driver_name().to_owned(),
                self.main_driver.model_name().to_owned(),
            ),
        };
        let _ = self.scheduler_submit(SchedulerCommand::RequestWake {
            thread_id: thread_id.clone(),
            wake: true,
        });
        let _ = self.scheduler_submit(SchedulerCommand::RequestSlot {
            thread_id: thread_id.clone(),
            driver,
            model,
        });
    }

    pub(crate) fn notify_clock_changed(&self) {
        if let Some(runtime) = self.runtime.get() {
            runtime.timer.notify_time_changed();
        }
    }

    pub(crate) fn flush_storage(&self) -> Result<(), KernelError> {
        self.with_storage(|storage| storage.flush())
    }

    pub(crate) fn wait_for_extension_idle(&self, timeout: Duration) -> agos_thread::IdleStatus {
        use agos_thread::IdleStatus;
        if self.shutting_down.load(Ordering::SeqCst) || !self.accepting.load(Ordering::SeqCst) {
            return IdleStatus::ShuttingDown;
        }
        let runtimes = self.extension_runtimes();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if self.shutting_down.load(Ordering::SeqCst) || !self.accepting.load(Ordering::SeqCst) {
                return IdleStatus::ShuttingDown;
            }
            let mut busy = false;
            let mut parked = 0usize;
            for runtime in &runtimes {
                if self.shutting_down.load(Ordering::SeqCst)
                    || !self.accepting.load(Ordering::SeqCst)
                {
                    return IdleStatus::ShuttingDown;
                }
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                match runtime.wait_idle(remaining) {
                    IdleStatus::Idle => {}
                    IdleStatus::Busy(_) | IdleStatus::Timeout => busy = true,
                    IdleStatus::ParkedRemain { count } => {
                        parked = parked.saturating_add(count);
                    }
                    IdleStatus::ShuttingDown => return IdleStatus::ShuttingDown,
                }
            }
            // Aggregate plugin instance health without a second tracking set.
            for instance in self.all_plugin_instances() {
                if self.shutting_down.load(Ordering::SeqCst)
                    || !self.accepting.load(Ordering::SeqCst)
                {
                    return IdleStatus::ShuttingDown;
                }
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                match instance.plugin.wait_idle(remaining) {
                    IdleStatus::Idle => {}
                    IdleStatus::Busy(_) | IdleStatus::Timeout => busy = true,
                    IdleStatus::ParkedRemain { count } => parked = parked.saturating_add(count),
                    IdleStatus::ShuttingDown => return IdleStatus::ShuttingDown,
                }
            }
            if !busy {
                return if parked > 0 {
                    IdleStatus::ParkedRemain { count: parked }
                } else {
                    IdleStatus::Idle
                };
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                let mut snapshot = agos_thread::BusySnapshot::default();
                for runtime in &runtimes {
                    let busy = runtime.busy_snapshot();
                    snapshot.pending = snapshot.pending.saturating_add(busy.pending);
                    snapshot.active = snapshot.active.saturating_add(busy.active);
                    snapshot.retiring = snapshot.retiring.saturating_add(busy.retiring);
                }
                let _ = snapshot;
                return IdleStatus::Timeout;
            }
            std::thread::sleep(Duration::from_millis(1).min(remaining));
        }
    }

    pub(crate) fn shutdown(&self) -> Result<(), KernelError> {
        if self.shutting_down.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.accepting.store(false, Ordering::SeqCst);
        let mut first_error: Option<KernelError> = None;

        // 1. Gate rejects new work; cancel in-flight tokens, deadlines, and retry/queue entries.
        let threads = self.registry_threads();
        for thread in &threads {
            thread.cancel_active_token();
        }
        let cancelled_deadlines = {
            let mut deadlines = self
                .deadlines
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *deadlines)
        };
        if let Some(runtime) = self.runtime.get() {
            for (_, (_, token)) in cancelled_deadlines {
                let _ = runtime.timer.cancel(&token);
            }
        }
        for thread_id in self.registry_ids() {
            self.scheduler_submit_lossy(SchedulerCommand::Cancel {
                thread_id: thread_id.clone(),
            });
        }

        // 2. Shut down Bot plugin instances in factory order.
        let bot_ids: Vec<BotId> = self
            .bots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        for bot_id in bot_ids {
            if let Err(error) =
                self.shutdown_bot_plugins(&bot_id, crate::plugins::ShutdownReason::ServiceShutdown)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }

        // 3. Shut down legacy extension runtimes in registration order.
        for runtime in self.extension_runtimes() {
            if let Err(error) = runtime.shutdown()
                && first_error.is_none()
            {
                first_error = Some(KernelError::Extension(error));
            }
        }

        // 3. Close/stop threads: interrupt lanes, wait briefly for lanes, detach subscribers.
        for thread_id in self.registry_ids() {
            self.submit_lane(
                thread_id,
                ThreadCommand::Interrupt {
                    reason: Some("shutdown".to_owned()),
                },
            );
        }
        let lane_deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let threads = self.registry_threads();
            if threads.iter().all(|thread| thread.is_lane_idle()) {
                break;
            }
            if std::time::Instant::now() >= lane_deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        for thread_id in self.registry_ids() {
            for subscription in self.take_subscriptions(&thread_id) {
                if let Some(thread) = self.registry_get(&thread_id) {
                    thread.unsubscribe(&subscription);
                }
            }
        }
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();

        // 4. Drain storage writer.
        let storage = {
            let mut guard = self
                .storage
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take()
        };
        if let Some(mut storage) = storage
            && let Err(error) = storage.shutdown()
            && first_error.is_none()
        {
            first_error = Some(KernelError::Storage(error));
        }

        // 5. Stop scheduler host and timer service, then join execution pool.
        if let Some(runtime) = self.runtime.get() {
            runtime.scheduler.shutdown();
            runtime.timer.shutdown();
            runtime.pool.shutdown();
        }
        self.clear_hooks();
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub(crate) fn shutdown_components_on_failure(&self) {
        self.accepting.store(false, Ordering::SeqCst);
        self.shutting_down.store(true, Ordering::SeqCst);
        if let Some(runtime) = self.runtime.get() {
            runtime.scheduler.shutdown();
            runtime.timer.shutdown();
            runtime.pool.shutdown();
        }
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.clear_hooks();
    }
}
