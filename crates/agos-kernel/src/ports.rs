//! Two-phase construction surfaces: ports first, hooks later, facade last.
//!
//! Spec: docs/architecture/kernel.md (INV-KER-2)

use crate::core::Core;
use crate::error::KernelError;
use agos_domain::{
    BotId, HistoryQuery, HistorySnapshot, IdGenerator, LogicalHistory, ThreadId, Timestamp,
    TurnSettled,
};
use agos_model::ModelDriver;
use agos_runtime_host::HostClock;
use agos_scheduler::SchedulerConfig;
use agos_storage::Storage;
use agos_thread::{
    ContextHook, ExtensionRuntime, ForkOptions, HistorySource, HistorySourceError, HookHost,
    HostError, LifecycleObserver, PreResponseGate, ThreadHost, ToolSource,
};
use std::sync::Arc;
use std::time::Duration;

/// Runtime host and scheduler configuration supplied to [`KernelPorts::new`].
#[derive(Debug, Clone)]
pub struct RuntimeHostConfig {
    /// Scheduler policy configuration.
    pub scheduler: SchedulerConfig,
    /// Number of execution pool worker threads (minimum 1).
    pub pool_workers: usize,
    /// Optional bounded execution pool queue capacity.
    pub pool_queue_capacity: Option<usize>,
    /// Maximum retryable model error retries per turn.
    pub max_model_retries: u32,
}

impl Default for RuntimeHostConfig {
    fn default() -> Self {
        Self {
            scheduler: SchedulerConfig::default(),
            pool_workers: 4,
            pool_queue_capacity: None,
            max_model_retries: 3,
        }
    }
}

impl RuntimeHostConfig {
    /// Construct a default runtime host configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the execution pool worker count.
    pub fn with_pool_workers(mut self, workers: usize) -> Self {
        self.pool_workers = workers.max(1);
        self
    }

    /// Set an optional bounded pool queue capacity.
    pub fn with_pool_queue_capacity(mut self, capacity: Option<usize>) -> Self {
        self.pool_queue_capacity = capacity;
        self
    }

    /// Set the scheduler configuration.
    pub fn with_scheduler(mut self, scheduler: SchedulerConfig) -> Self {
        self.scheduler = scheduler;
        self
    }

    /// Set the per-turn retryable model error retry limit.
    pub fn with_max_model_retries(mut self, max_model_retries: u32) -> Self {
        self.max_model_retries = max_model_retries;
        self
    }
}

/// Hooks and extension runtimes installed by [`crate::Kernel::assemble`].
///
/// Registration order is execution order; the kernel never reorders hooks.
#[derive(Default)]
pub struct KernelHooks {
    /// Context hooks in combination-root order (tools bundle, then next bundle).
    pub context_hooks: Vec<Arc<dyn ContextHook>>,
    /// Tool sources in combination-root order (tools bundle, then next bundle).
    pub tool_hooks: Vec<Arc<dyn ToolSource>>,
    /// Lifecycle observers in combination-root order.
    pub lifecycle_hooks: Vec<Arc<dyn LifecycleObserver>>,
    /// Pre-response gates in invocation order.
    pub pre_response_gates: Vec<Arc<dyn PreResponseGate>>,
    /// Extension runtimes in registration order.
    pub extension_runtimes: Vec<Arc<dyn ExtensionRuntime>>,
}

impl KernelHooks {
    /// Construct empty hooks.
    pub fn new() -> Self {
        Self::default()
    }

    /// Append context hooks, preserving call order.
    pub fn with_context_hooks(
        mut self,
        hooks: impl IntoIterator<Item = Arc<dyn ContextHook>>,
    ) -> Self {
        self.context_hooks.extend(hooks);
        self
    }

    /// Append tool sources, preserving call order.
    pub fn with_tool_hooks(mut self, hooks: impl IntoIterator<Item = Arc<dyn ToolSource>>) -> Self {
        self.tool_hooks.extend(hooks);
        self
    }

    /// Append lifecycle observers, preserving call order.
    pub fn with_lifecycle_hooks(
        mut self,
        hooks: impl IntoIterator<Item = Arc<dyn LifecycleObserver>>,
    ) -> Self {
        self.lifecycle_hooks.extend(hooks);
        self
    }

    /// Append pre-response gates, preserving call order.
    pub fn with_pre_response_gates(
        mut self,
        gates: impl IntoIterator<Item = Arc<dyn PreResponseGate>>,
    ) -> Self {
        self.pre_response_gates.extend(gates);
        self
    }

    /// Append extension runtimes, preserving call order.
    pub fn with_extension_runtimes(
        mut self,
        runtimes: impl IntoIterator<Item = Arc<dyn ExtensionRuntime>>,
    ) -> Self {
        self.extension_runtimes.extend(runtimes);
        self
    }
}

/// Input accepted by [`crate::Kernel::assemble`]: either transitional legacy
/// hooks or a compiled plugin factory registry.
pub trait KernelAssemblyInput {
    /// Convert into installation pieces consumed by restore assembly.
    fn into_assembly_parts(self) -> (KernelHooks, Option<agos_plugin::PluginRegistry>);
}

impl KernelAssemblyInput for KernelHooks {
    fn into_assembly_parts(self) -> (KernelHooks, Option<agos_plugin::PluginRegistry>) {
        (self, None)
    }
}

impl KernelAssemblyInput for agos_plugin::PluginRegistry {
    fn into_assembly_parts(self) -> (KernelHooks, Option<agos_plugin::PluginRegistry>) {
        (KernelHooks::default(), Some(self))
    }
}

impl KernelAssemblyInput for (KernelHooks, agos_plugin::PluginRegistry) {
    fn into_assembly_parts(self) -> (KernelHooks, Option<agos_plugin::PluginRegistry>) {
        (self.0, Some(self.1))
    }
}

/// Cloneable read-only history port produced in phase one.
#[derive(Clone)]
pub struct HistoryPort {
    core: Arc<Core>,
}

impl HistoryPort {
    pub(crate) fn new(core: Arc<Core>) -> Self {
        Self { core }
    }

    /// Query a bot-owned thread's merged logical history snapshot.
    pub fn thread_history(
        &self,
        bot: &BotId,
        thread: &ThreadId,
        query: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError> {
        <Core as HookHost>::thread_history(&self.core, bot, thread, query)
    }

    /// Load the full logical history view for one bot-owned thread.
    pub fn full_history(
        &self,
        bot: &BotId,
        thread: &ThreadId,
    ) -> Result<LogicalHistory, HostError> {
        <Core as HookHost>::full_history(&self.core, bot, thread)
    }

    /// List thread identifiers owned by one bot.
    pub fn bot_threads(&self, bot: &BotId) -> Result<Vec<ThreadId>, HostError> {
        <Core as HookHost>::list_bot_threads(&self.core, bot)
    }

    /// List durable terminal root turns for one bot.
    pub fn settled_turns(&self, bot: &BotId) -> Result<Vec<TurnSettled>, HostError> {
        <Core as HookHost>::settled_turns(&self.core, bot)
    }
}

fn map_history_source_error(error: HostError) -> HistorySourceError {
    match error {
        HostError::NotFound => HistorySourceError::NotFound,
        HostError::Conflict(message) => {
            if message.contains("denied") {
                HistorySourceError::Forbidden
            } else {
                HistorySourceError::Unavailable(message)
            }
        }
        other => HistorySourceError::Unavailable(other.to_string()),
    }
}

impl HistorySource for HistoryPort {
    fn thread_history(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
    ) -> Result<LogicalHistory, HistorySourceError> {
        self.full_history(bot_id, thread_id)
            .map_err(map_history_source_error)
    }

    fn bot_threads(&self, bot_id: &BotId) -> Result<Vec<ThreadId>, HistorySourceError> {
        HistoryPort::bot_threads(self, bot_id).map_err(map_history_source_error)
    }

    fn settled_turns(&self, bot_id: &BotId) -> Result<Vec<TurnSettled>, HistorySourceError> {
        HistoryPort::settled_turns(self, bot_id).map_err(map_history_source_error)
    }
}

/// Cloneable fork factory produced in phase one.
#[derive(Clone)]
pub struct ForkFactory {
    core: Arc<Core>,
}

impl ForkFactory {
    pub(crate) fn new(core: Arc<Core>) -> Self {
        Self { core }
    }

    /// Create an automated fork thread from `source` by round-tripping through
    /// its lane. Code-created extension forks are always `Automated`.
    pub fn fork_thread(
        &self,
        source: ThreadId,
        mut options: ForkOptions,
    ) -> Result<ThreadId, KernelError> {
        options.origin = agos_domain::ThreadOrigin::Automated;
        self.core.fork_thread_from_lane(source, options)
    }
}

/// Phase-one port object that can be handed to extension constructors before
/// the kernel facade exists.
pub struct KernelPorts {
    pub(crate) core: Arc<Core>,
}

impl KernelPorts {
    /// Construct phase-one ports without starting runtime threads or recovery.
    pub fn new(
        storage: Storage,
        main_driver: Arc<dyn ModelDriver>,
        clock: Arc<dyn HostClock>,
        ids: Arc<dyn IdGenerator>,
        config: RuntimeHostConfig,
    ) -> Self {
        let core = Core::new(storage, main_driver, clock, ids, config);
        Self { core }
    }

    /// Set the root directory for per-Bot plugin data directories.
    pub fn with_plugin_data_root(self, root: std::path::PathBuf) -> Self {
        self.core.set_plugin_data_root(root);
        self
    }

    /// Set the default initial plugin registrations for newly created Bots.
    pub fn with_default_plugins(self, plugins: Vec<agos_domain::BotPluginRegistration>) -> Self {
        self.core.set_default_plugins(plugins);
        self
    }

    /// Replace the default background/internal driver (None keeps main driver).
    pub fn with_background_driver(
        self,
        driver: Option<Arc<dyn ModelDriver>>,
    ) -> Result<Self, KernelError> {
        if let Some(driver) = driver {
            self.core.set_background_driver(driver);
        }
        Ok(self)
    }

    /// The extension-facing host port (does not expose the Kernel facade).
    pub fn hook_host(&self) -> Arc<dyn HookHost> {
        Arc::clone(&self.core) as Arc<dyn HookHost>
    }

    /// The thread-facing host port.
    pub fn thread_host(&self) -> Arc<dyn ThreadHost> {
        Arc::clone(&self.core) as Arc<dyn ThreadHost>
    }

    /// The bot-facing thread close host port.
    pub fn bot_thread_host(&self) -> Arc<dyn agos_bot::BotThreadHost> {
        Arc::clone(&self.core) as Arc<dyn agos_bot::BotThreadHost>
    }

    /// Read-only history port.
    pub fn history_port(&self) -> HistoryPort {
        HistoryPort::new(Arc::clone(&self.core))
    }

    /// Fork factory port.
    pub fn fork_factory(&self) -> ForkFactory {
        ForkFactory::new(Arc::clone(&self.core))
    }

    /// Default background/internal model driver.
    pub fn background_driver(&self) -> Arc<dyn ModelDriver> {
        self.core.background_driver()
    }

    /// Injected identifier generator.
    pub fn ids(&self) -> Arc<dyn IdGenerator> {
        Arc::clone(&self.core.ids)
    }

    /// Injected current timestamp.
    pub fn now(&self) -> Timestamp {
        self.core.now()
    }

    pub(crate) fn into_core(self) -> Arc<Core> {
        self.core
    }
}

/// Convenience helper to build the default runtime host configuration.
pub fn default_runtime_host_config() -> RuntimeHostConfig {
    RuntimeHostConfig::default()
}

/// Convenience helper to wait on idle duration.
pub fn idle_timeout(timeout: Duration) -> Duration {
    timeout
}
