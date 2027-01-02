//! Isolated per-case runner: real kernel traces, live eval, and reporting glue.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/threads.md,
//! docs/architecture/kernel.md, docs/architecture/models.md

use std::collections::{BTreeMap, HashMap};
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agos_bot::MemorySubsystem;
use agos_bot::memory::config::MemoryConfig;
use agos_bot::memory::render::{ContextMetrics, ContextMetricsSnapshot};
use agos_domain::RootTurnKey;
use agos_domain::{
    BotId, ContentBlock, Delivery, DeterministicIdGenerator, EventEnvelope, EventPayload,
    HistoryQuery, IdGenerator, InboxItem, ItemType, Message, MessageSource, Provenance,
    ThreadEventBatch, ThreadEventDelivery, ThreadId, ThreadSubscriber, Timestamp, TurnOutcome,
    TurnSettled,
};
use agos_domain::{BotPluginRegistration, JsonValue, PluginId, PluginVersion};
use agos_kernel::{Kernel, KernelHooks, KernelPorts, RuntimeHostConfig};
use agos_model::{CancellationToken, ModelDriver, ModelError, ModelInput, ModelStream};
use agos_plugin::{
    BotDeleteCtx, BotPlugin, BotStartupCtx, Capability, CoreBlockProposal, HookOutcome,
    PluginBlockDraft, PluginError, PluginFactory, PluginManifest, PluginOpenCtx, PluginOpenError,
    PluginRegistry, ProposalSet, ShutdownCtx, ThreadHookCtx, ThreadHookMask, ThreadHookRegistrar,
    ThreadHookStage, ThreadLifecycleCtx,
};
use agos_runtime_host::{HostClock, SystemClock};
use agos_storage::Storage;
use agos_thread::{
    ContextHook, HistorySource, IdleStatus, LifecycleObserver, SpecialBoundary, ToolSource, WakeCtx,
};

use crate::case::{Case, Trace, TraceRole};
use crate::driver::{
    BenchDriver, ProviderAdapterDriver, ScriptedResponse, adapt_provider_input, map_tool_call_event,
};
use crate::grade::{EmptyGradingPolicy, Status, grade_output};
use crate::judge::{JudgeClient, LlmJudgeResult, build_judge_prompt, run_llm_judge};
use crate::memory::{
    BaselineContextHook, InternalDriver, InternalStats, MemoryBackend, MemoryMode,
};
use crate::report::{CaseResult, MemoryContextStats, TurnMemoryContextStats};
use crate::retry::RetryPolicy;
use crate::tools::{CountingToolSource, ToolPhase, ToolState, WorldToolSource};

/// Multiplier deriving the default total eval tool-call cap from the effective
/// `max_tool_steps` round cap.
pub const DEFAULT_MAX_TOOL_CALLS_PER_STEP: usize = 4;

/// Eval-turn backend selection.
pub enum EvalMode {
    /// `--no-live`: skip the read eval turn model call.
    Skip,
    /// Real OpenAI-compatible driver.
    Live(Arc<dyn ModelDriver>),
    /// Independent main and background drivers for real memory live runs.
    LiveWithBackground {
        /// Main scripted/live driver.
        main: Arc<dyn ModelDriver>,
        /// Independent background driver for recall/collector/tidy tasks.
        background: Arc<dyn ModelDriver>,
    },
    /// Local scripted responses for deterministic runner tests.
    Scripted(Vec<ScriptedResponse>),
}

impl EvalMode {
    fn main_live_driver(&self) -> Option<Arc<dyn ModelDriver>> {
        match self {
            Self::Live(driver) => Some(Arc::clone(driver)),
            Self::LiveWithBackground { main, .. } => Some(Arc::clone(main)),
            Self::Skip | Self::Scripted(_) => None,
        }
    }

    fn background_driver(&self) -> Option<Arc<dyn ModelDriver>> {
        match self {
            Self::LiveWithBackground { background, .. } => Some(Arc::clone(background)),
            _ => None,
        }
    }
}

/// Optional LLM rubric judge backend selection.
pub enum JudgeMode {
    /// Judge disabled (`--llm-judge` not passed).
    Disabled,
    /// Judge enabled under `--no-live`: report SKIPPED without calling a model.
    Skip {
        /// Judge model identifier recorded in the report.
        model: String,
    },
    /// Judge enabled with a live client.
    Live {
        /// Judge transport.
        client: Arc<dyn JudgeClient>,
        /// Judge model identifier recorded in the report.
        model: String,
    },
}

impl JudgeMode {
    /// Whether the judge switch is enabled (live or no-live skip).
    pub fn enabled(&self) -> bool {
        !matches!(self, Self::Disabled)
    }

    /// Record a SKIPPED judge result when the judge is enabled.
    pub fn skipped_result(&self, reason: impl Into<String>) -> Option<LlmJudgeResult> {
        match self {
            Self::Disabled => None,
            Self::Skip { model } => Some(LlmJudgeResult::skipped(
                model,
                "no-live: LLM judge skipped (real model not called)",
            )),
            Self::Live { model, .. } => Some(LlmJudgeResult::skipped(model, reason)),
        }
    }

    fn run(
        &self,
        rubric: &str,
        final_output: &str,
        eval_user: Option<&str>,
        retry: &RetryPolicy,
        timeout: Duration,
    ) -> Option<LlmJudgeResult> {
        match self {
            Self::Disabled => None,
            Self::Skip { model } => Some(LlmJudgeResult::skipped(
                model,
                "no-live: LLM judge skipped (real model not called)",
            )),
            Self::Live { client, model } => {
                if rubric.trim().is_empty() {
                    return Some(LlmJudgeResult::skipped(
                        model,
                        "manual_rubric is empty; LLM judge skipped",
                    ));
                }
                let prompt = build_judge_prompt(rubric, final_output, eval_user);
                Some(run_llm_judge(
                    Arc::clone(client),
                    &prompt,
                    model,
                    retry,
                    timeout,
                ))
            }
        }
    }
}

/// Per-case run configuration.
pub struct CaseConfig {
    /// Selected memory baseline.
    pub memory_mode: MemoryMode,
    /// Eval model name for reports and driver identity.
    pub model: String,
    /// Base URL for reports.
    pub base_url: String,
    /// Keep the temporary home directory after the case.
    pub keep_tmp: bool,
    /// Timeout for each scripted/live turn wait.
    pub timeout: Duration,
    /// Policy for empty grading criteria.
    pub empty_grading: EmptyGradingPolicy,
    /// Eval turn backend.
    pub eval: EvalMode,
    /// Runner-side explicit retry policy for live eval model calls.
    pub retry: RetryPolicy,
    /// Cap on eval tool-call rounds; effective limit is the smaller of this
    /// and the case's `eval_turn.max_tool_steps`.
    pub max_tool_steps: usize,
    /// Optional tighter cap on total eval tool calls; effective limit is the
    /// smaller of this and `effective max_tool_steps * 4`.
    pub max_tool_calls: Option<usize>,
    /// Optional LLM rubric judge backend.
    pub judge: JudgeMode,
}

struct RunFailure {
    status: Status,
    message: String,
}

impl RunFailure {
    fn failed(message: impl Into<String>) -> Self {
        Self {
            status: Status::Error,
            message: message.into(),
        }
    }

    fn unsupported(message: impl Into<String>) -> Self {
        Self {
            status: Status::Unsupported,
            message: message.into(),
        }
    }
}

struct RunVerdict {
    status: Status,
    missing_include: Vec<String>,
    hit_exclude: Vec<String>,
    final_output: String,
    error: Option<String>,
    reason: Option<String>,
}

impl RunVerdict {
    fn skipped(reason: impl Into<String>) -> Self {
        Self {
            status: Status::Skipped,
            missing_include: Vec::new(),
            hit_exclude: Vec::new(),
            final_output: String::new(),
            error: None,
            reason: Some(reason.into()),
        }
    }
}

static NEXT_TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempHome {
    path: PathBuf,
    keep: bool,
}

impl TempHome {
    fn new(case_id: &str, keep: bool) -> Result<Self, String> {
        let counter = NEXT_TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis())
            .unwrap_or(0);
        let safe_id: String = case_id
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                    ch
                } else {
                    '_'
                }
            })
            .collect();
        let path = std::env::temp_dir().join(format!(
            "agos-memory-bench-{}-{}-{}-{}",
            std::process::id(),
            safe_id,
            millis,
            counter
        ));
        if path.exists() {
            let _ = std::fs::remove_dir_all(&path);
        }
        std::fs::create_dir_all(&path)
            .map_err(|error| format!("failed to create temp home {}: {error}", path.display()))?;
        Ok(Self { path, keep })
    }

    fn db_path(&self) -> PathBuf {
        self.path.join("agos.db")
    }

    fn kept_path(&self) -> Option<String> {
        self.keep.then(|| self.path.display().to_string())
    }
}

impl Drop for TempHome {
    fn drop(&mut self) {
        if !self.keep {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

struct EventCollector {
    events: Mutex<Vec<EventEnvelope>>,
}

impl EventCollector {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
        })
    }

    fn last_model_failure(&self) -> Option<String> {
        let events = self.events.lock().unwrap_or_else(PoisonError::into_inner);
        events.iter().rev().find_map(|event| {
            if let EventPayload::ModelFailed(payload) = &event.payload {
                let code = payload.error.agos_code.as_deref().unwrap_or("model_failed");
                Some(format!("{code}: {}", payload.error.message))
            } else {
                None
            }
        })
    }
}

impl ThreadSubscriber for EventCollector {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(batch.events.iter().cloned());
    }

    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        let _ = delivery;
    }
}

/// Observer collecting settled root turns for synchronized step waits.
pub struct SettledObserver {
    settled: Mutex<Vec<TurnSettled>>,
    cv: Condvar,
}

impl SettledObserver {
    /// Construct an empty observer.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            settled: Mutex::new(Vec::new()),
            cv: Condvar::new(),
        })
    }

    /// Number of settled turns recorded for one thread.
    pub fn count_for(&self, thread_id: &ThreadId) -> usize {
        self.settled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|settled| &settled.thread_id == thread_id)
            .count()
    }

    /// Wait for the next settlement after `baseline` for one thread.
    pub fn wait_next(
        &self,
        thread_id: &ThreadId,
        baseline: usize,
        timeout: Duration,
    ) -> Option<TurnSettled> {
        let deadline = Instant::now() + timeout;
        let mut guard = self.settled.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let matched: Vec<&TurnSettled> = guard
                .iter()
                .filter(|settled| &settled.thread_id == thread_id)
                .collect();
            if matched.len() > baseline {
                return Some(matched[baseline].clone());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let (next, _) = self
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next;
        }
    }
}

impl LifecycleObserver for SettledObserver {
    fn on_turn_settled(&self, settled: &TurnSettled) {
        self.settled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(settled.clone());
        self.cv.notify_all();
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Routes real-mode fork requests carrying internal memory task markers to the
/// configured internal/background driver while main requests stay on the
/// bench driver. Forks inherit this same driver from their source Thread so
/// provider/model/options identity remains stable.
struct ForkAwareDriver {
    main: Arc<dyn ModelDriver>,
    internal: Option<Arc<dyn ModelDriver>>,
}

impl ModelDriver for ForkAwareDriver {
    fn driver_name(&self) -> &str {
        self.main.driver_name()
    }

    fn model_name(&self) -> &str {
        self.main.model_name()
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        if let Some(internal) = &self.internal
            && input_is_internal_memory_task(&input)
        {
            // Apply the same provider-safe tool-name adaptation as the main
            // live boundary so provider-visible tools/system bytes stay identical.
            let (adapted, aliases) = adapt_provider_input(&input);
            struct AliasStream {
                inner: Box<dyn ModelStream>,
                aliases: HashMap<String, String>,
            }
            impl ModelStream for AliasStream {
                fn next_event(&mut self) -> Option<agos_model::ModelEvent> {
                    self.inner
                        .next_event()
                        .map(|event| map_tool_call_event(event, &self.aliases))
                }
            }
            return internal.stream(adapted).map(|stream| {
                Box::new(AliasStream {
                    inner: stream,
                    aliases,
                }) as Box<dyn ModelStream>
            });
        }
        self.main.stream(input)
    }
}

fn input_is_internal_memory_task(input: &ModelInput) -> bool {
    crate::memory::input_internal_task_kind(input).is_some()
}

struct BenchToolsFactory {
    tools: Arc<dyn ToolSource>,
    baseline: Option<Arc<dyn ContextHook>>,
}

impl BenchToolsFactory {
    fn shared(
        tools: Arc<dyn ToolSource>,
        baseline: Option<Arc<dyn ContextHook>>,
    ) -> Arc<dyn PluginFactory> {
        Arc::new(Self { tools, baseline })
    }
    fn manifest() -> PluginManifest {
        PluginManifest::new(
            PluginId::new("bench_tools").expect("valid bench plugin id"),
            PluginVersion::new(1, 0, 0),
            std::collections::BTreeSet::from([
                Capability::ToolProvider,
                Capability::SpecialBlocks,
                Capability::ThreadHooks,
            ]),
            std::collections::BTreeSet::from([agos_domain::SpecialKind::MemoryContext]),
        )
    }
}

impl PluginFactory for BenchToolsFactory {
    fn manifest(&self) -> PluginManifest {
        Self::manifest()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }
    fn open(&self, _ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        Ok(Arc::new(BenchToolsPlugin {
            manifest: Self::manifest(),
            tools: Arc::clone(&self.tools),
            baseline: self.baseline.clone(),
        }))
    }
}

struct BenchToolsPlugin {
    manifest: PluginManifest,
    tools: Arc<dyn ToolSource>,
    baseline: Option<Arc<dyn ContextHook>>,
}

impl BotPlugin for BenchToolsPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        Some(Arc::clone(&self.tools))
    }
    fn on_thread_lifecycle(
        &self,
        _ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        if self.baseline.is_some() {
            reg.register(ThreadHookMask::from_stage(
                ThreadHookStage::FirstModelRequest,
            ))?;
        }
        Ok(())
    }
    fn on_thread_hook(&self, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        if ctx.stage != ThreadHookStage::FirstModelRequest {
            return HookOutcome::Empty;
        }
        let Some(baseline) = &self.baseline else {
            return HookOutcome::Empty;
        };
        let wake = WakeCtx {
            bot_id: ctx.thread.bot_id.clone(),
            thread_id: ctx.thread.thread_id.clone(),
            root: ctx.root.cloned().unwrap_or_else(|| RootTurnKey {
                thread_id: ctx.thread.thread_id.clone(),
                trigger_message_id: ctx.trigger_message_id.cloned().unwrap_or_else(|| {
                    agos_domain::MessageId::parse("msg_01800000-0000-7000-8000-000000000000")
                        .expect("placeholder")
                }),
            }),
            trigger_message_id: ctx.trigger_message_id.cloned().unwrap_or_else(|| {
                agos_domain::MessageId::parse("msg_01800000-0000-7000-8000-000000000000")
                    .expect("placeholder")
            }),
            task_tag: ctx.thread.task_tag.clone(),
            task_context: (*ctx.task_context).clone(),
            history: ctx.history.clone(),
            delivered_message_ids: ctx.delivered_message_ids.to_vec(),
            core_state: Default::default(),
        };
        let proposals = baseline.special_proposals(&wake, SpecialBoundary::FirstModelRequest);
        let core_blocks: Vec<CoreBlockProposal> = proposals
            .into_iter()
            .map(|proposal| CoreBlockProposal {
                source: proposal.source,
                provenance: proposal.provenance,
                payload: proposal.payload,
            })
            .collect();
        if core_blocks.is_empty() {
            HookOutcome::Empty
        } else {
            HookOutcome::Propose(ProposalSet {
                blocks: Vec::<PluginBlockDraft>::new(),
                core_blocks,
            })
        }
    }
    fn startup(&self, _ctx: &BotStartupCtx) -> Result<(), PluginError> {
        Ok(())
    }
    fn on_bot_deleted(&self, _ctx: &BotDeleteCtx) {}
    fn shutdown(&self, _ctx: &ShutdownCtx) -> Result<(), PluginError> {
        Ok(())
    }
}

struct CountingPluginFactory {
    inner: Arc<dyn PluginFactory>,
    counter: Arc<AtomicU64>,
}

impl PluginFactory for CountingPluginFactory {
    fn manifest(&self) -> PluginManifest {
        self.inner.manifest()
    }
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        self.inner.validate_config(config)
    }
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        let plugin = self.inner.open(ctx)?;
        Ok(Arc::new(CountingPlugin {
            inner: plugin,
            counter: Arc::clone(&self.counter),
        }))
    }
}

struct CountingPlugin {
    inner: Arc<dyn BotPlugin>,
    counter: Arc<AtomicU64>,
}

impl BotPlugin for CountingPlugin {
    fn manifest(&self) -> &PluginManifest {
        self.inner.manifest()
    }
    fn system_sections(&self) -> Vec<agos_model::SystemSection> {
        self.inner.system_sections()
    }
    fn system_sections_for_history(
        &self,
        history: &agos_domain::LogicalHistory,
    ) -> Vec<agos_model::SystemSection> {
        self.inner.system_sections_for_history(history)
    }
    fn observe_system_history(&self, history: &agos_domain::LogicalHistory) {
        self.inner.observe_system_history(history);
    }
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        self.inner.tool_source().map(|source| {
            Arc::new(CountingToolSource::new(source, Arc::clone(&self.counter)))
                as Arc<dyn ToolSource>
        })
    }
    fn on_thread_lifecycle(
        &self,
        ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        self.inner.on_thread_lifecycle(ctx, reg)
    }
    fn on_thread_hook(&self, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        self.inner.on_thread_hook(ctx)
    }
    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError> {
        self.inner.startup(ctx)
    }
    fn on_bot_deleted(&self, ctx: &BotDeleteCtx) {
        self.inner.on_bot_deleted(ctx)
    }
    fn shutdown(&self, ctx: &ShutdownCtx) -> Result<(), PluginError> {
        self.inner.shutdown(ctx)
    }
    fn busy_snapshot(&self) -> agos_thread::BusySnapshot {
        self.inner.busy_snapshot()
    }
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        self.inner.wait_idle(timeout)
    }
    fn work_counts(&self) -> agos_thread::WorkCounts {
        self.inner.work_counts()
    }
    fn background_thread(&self, thread_id: &ThreadId) -> Vec<agos_domain::ToolCallId> {
        self.inner.background_thread(thread_id)
    }
    fn cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<agos_domain::ToolCallId> {
        self.inner.cancel_thread_work(thread_id, reason, wake)
    }
    fn converge_closed_threads(&self, closed: &[ThreadId]) -> Result<(), PluginError> {
        self.inner.converge_closed_threads(closed)
    }
}

struct RunState {
    kernel: Option<Kernel>,
    _memory: Option<MemorySubsystem>,
    main_driver: Arc<BenchDriver>,
    background_stats: Arc<InternalStats>,
    internal_tool_calls: Arc<AtomicU64>,
    tool_state: Arc<ToolState>,
    world_tools: Arc<WorldToolSource>,
    baseline: Option<Arc<MemoryBackend>>,
    real_background: Option<Arc<dyn ModelDriver>>,
    memory_backend_label: Option<String>,
    memory_metrics: Option<ContextMetrics>,
    memory_metrics_accumulated: ContextMetricsSnapshot,
    db_path: PathBuf,
    home_path: PathBuf,
    generation: u64,
    timeout: Duration,
    mode: MemoryMode,
    bot_ids: BTreeMap<String, BotId>,
    thread_ids: BTreeMap<String, ThreadId>,
    collectors: HashMap<ThreadId, Arc<EventCollector>>,
    settled: Arc<SettledObserver>,
}

impl RunState {
    fn create(case: &Case, config: &CaseConfig, temp: &TempHome) -> Result<Self, RunFailure> {
        let tool_names = case.all_tool_names();
        let tool_state = Arc::new(ToolState::new(case.world.clone()));
        let world_tools = Arc::new(WorldToolSource::new(&tool_names, Arc::clone(&tool_state)));
        let baseline = if config.memory_mode == MemoryMode::Real {
            None
        } else {
            Some(Arc::new(MemoryBackend::new(
                config.memory_mode,
                case.oracle_memory.as_ref(),
            )))
        };
        let background_stats = Arc::new(InternalStats::default());
        let mut real_background: Option<Arc<dyn ModelDriver>> = None;
        let memory_backend_label = if config.memory_mode == MemoryMode::Real {
            if let Some(driver) = config.eval.background_driver() {
                real_background = Some(Arc::new(InternalDriver::live(
                    driver,
                    config.retry.clone(),
                    config.timeout,
                    Arc::clone(&background_stats),
                    config.model.clone(),
                )) as Arc<dyn ModelDriver>);
                Some("live-rig".to_owned())
            } else {
                real_background = Some(
                    Arc::new(InternalDriver::stub(Arc::clone(&background_stats)))
                        as Arc<dyn ModelDriver>,
                );
                Some("stub".to_owned())
            }
        } else {
            None
        };
        let main_driver = Arc::new(
            BenchDriver::new(config.model.clone(), config.eval.main_live_driver())
                .with_retry(config.retry.clone())
                .with_timeout(config.timeout),
        );
        let mut state = Self {
            kernel: None,
            _memory: None,
            main_driver,
            background_stats,
            internal_tool_calls: Arc::new(AtomicU64::new(0)),
            tool_state,
            world_tools,
            baseline,
            real_background,
            memory_backend_label,
            memory_metrics: None,
            memory_metrics_accumulated: ContextMetricsSnapshot::default(),
            db_path: temp.db_path(),
            home_path: temp.path.clone(),
            generation: 0,
            timeout: config.timeout,
            mode: config.memory_mode,
            bot_ids: BTreeMap::new(),
            thread_ids: BTreeMap::new(),
            collectors: HashMap::new(),
            settled: SettledObserver::new(),
        };
        state.build_kernel()?;
        Ok(state)
    }

    fn build_kernel(&mut self) -> Result<(), RunFailure> {
        if let Some(metrics) = self.memory_metrics.take() {
            self.memory_metrics_accumulated.merge(&metrics.snapshot());
        }
        let storage = Storage::open(&self.db_path).map_err(|error| {
            RunFailure::failed(format!(
                "failed to open storage {}: {error}",
                self.db_path.display()
            ))
        })?;
        let clock: Arc<dyn HostClock> = Arc::new(SystemClock);
        let base_ms = 1_700_000_000_000_u64.saturating_add(self.generation * 1_000_000_000);
        let ids: Arc<dyn IdGenerator> = Arc::new(DeterministicIdGenerator::new(base_ms));
        let kernel_main_driver: Arc<dyn ModelDriver> = if self.mode == MemoryMode::Real {
            Arc::new(ForkAwareDriver {
                main: Arc::clone(&self.main_driver) as Arc<dyn ModelDriver>,
                internal: self.real_background.clone(),
            })
        } else {
            Arc::clone(&self.main_driver) as Arc<dyn ModelDriver>
        };
        let ports = KernelPorts::new(
            storage,
            kernel_main_driver,
            clock,
            ids,
            RuntimeHostConfig::default(),
        );
        let ports = if self.mode == MemoryMode::Real {
            // Fresh background tasks (tidy/subagent) use the kernel background
            // driver directly instead of ForkAwareDriver, so adapt them here too.
            let background = self
                .real_background
                .clone()
                .map(|driver| Arc::new(ProviderAdapterDriver::new(driver)) as Arc<dyn ModelDriver>);
            ports.with_background_driver(background).map_err(|error| {
                RunFailure::failed(format!("background driver setup failed: {error}"))
            })?
        } else {
            ports
        };
        let mut factories: Vec<Arc<dyn PluginFactory>> = Vec::new();
        let baseline_hook = self.baseline.as_ref().map(|backend| {
            Arc::new(BaselineContextHook::new(Arc::clone(backend))) as Arc<dyn ContextHook>
        });
        factories.push(BenchToolsFactory::shared(
            Arc::clone(&self.world_tools) as Arc<dyn ToolSource>,
            baseline_hook,
        ));
        if self.mode == MemoryMode::Real {
            let hook_host = ports.hook_host();
            let history: Arc<dyn HistorySource> = Arc::new(ports.history_port());
            let subsystem = MemorySubsystem::new(
                MemoryConfig::default(),
                self.home_path.clone(),
                hook_host,
                history,
            )
            .map_err(|error| {
                RunFailure::failed(format!("memory subsystem setup failed: {error}"))
            })?;
            self.memory_metrics = Some(subsystem.context_metrics());
            let subsystem = Arc::new(subsystem);
            let memory_factory = agos_bot::MemoryPluginFactory::shared(Arc::clone(&subsystem));
            factories.push(Arc::new(CountingPluginFactory {
                inner: memory_factory,
                counter: Arc::clone(&self.internal_tool_calls),
            }));
            let _ = subsystem;
        }
        let settled = SettledObserver::new();
        let mut defaults = Vec::new();
        for factory in &factories {
            let manifest = factory.manifest();
            let config = JsonValue::Object(Default::default());
            factory
                .validate_config(&config)
                .map_err(|error| RunFailure::failed(format!("bench plugin config: {error}")))?;
            defaults.push(BotPluginRegistration::new(
                manifest.id.clone(),
                manifest.version,
                config,
            ));
        }
        let ports = ports
            .with_plugin_data_root(self.home_path.clone())
            .with_default_plugins(defaults);
        let hooks = KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&settled) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        };
        let kernel = Kernel::assemble(
            ports,
            (
                hooks,
                PluginRegistry::try_from_factories(factories)
                    .map_err(|error| RunFailure::failed(format!("plugin registry: {error}")))?,
            ),
        )
        .map_err(|error| RunFailure::failed(format!("kernel assemble failed: {error}")))?;
        self.kernel = Some(kernel);
        self._memory = None;
        self.settled = settled;
        let existing: Vec<ThreadId> = self.thread_ids.values().cloned().collect();
        self.collectors.clear();
        for thread_id in existing {
            self.attach_collector(&thread_id)?;
        }
        Ok(())
    }

    fn kernel(&self) -> Result<&Kernel, RunFailure> {
        self.kernel
            .as_ref()
            .ok_or_else(|| RunFailure::failed("kernel is not running"))
    }

    fn attach_collector(&mut self, thread_id: &ThreadId) -> Result<(), RunFailure> {
        let collector = EventCollector::new();
        self.kernel()?
            .subscribe_thread(thread_id, collector.clone())
            .map_err(|error| RunFailure::failed(format!("subscribe thread: {error}")))?;
        self.collectors.insert(thread_id.clone(), collector);
        Ok(())
    }

    fn ensure_bot(&mut self, case_key: &str) -> Result<BotId, RunFailure> {
        if let Some(id) = self.bot_ids.get(case_key) {
            return Ok(id.clone());
        }
        let id = self
            .kernel()?
            .create_bot(Some(format!("bench-{case_key}")), None)
            .map_err(|error| RunFailure::failed(format!("create bot {case_key}: {error}")))?;
        if let Some(baseline) = &self.baseline {
            baseline.register_bot(id.clone(), case_key);
        }
        self.bot_ids.insert(case_key.to_owned(), id.clone());
        Ok(id)
    }

    fn ensure_thread(&mut self, thread_key: &str, bot_key: &str) -> Result<ThreadId, RunFailure> {
        if let Some(id) = self.thread_ids.get(thread_key) {
            let id = id.clone();
            if !self.collectors.contains_key(&id) {
                self.attach_collector(&id)?;
            }
            return Ok(id);
        }
        let bot_id = self.ensure_bot(bot_key)?;
        let thread = self
            .kernel()?
            .create_thread(&bot_id, Some(thread_key.to_owned()), None)
            .map_err(|error| RunFailure::failed(format!("create thread {thread_key}: {error}")))?;
        self.thread_ids
            .insert(thread_key.to_owned(), thread.clone());
        self.attach_collector(&thread)?;
        Ok(thread)
    }

    fn history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, RunFailure> {
        self.kernel()?
            .history(thread_id, HistoryQuery::default())
            .map(|page| page.messages)
            .map_err(|error| RunFailure::failed(format!("read thread history: {error}")))
    }

    fn send_user(&self, thread_id: &ThreadId, text: &str) -> Result<(), RunFailure> {
        let client_id = "memory-bench".to_owned();
        let id = self.kernel()?.ids().next_message_id();
        let item = InboxItem::new(
            id.clone(),
            ItemType::User,
            Delivery::Steer,
            true,
            MessageSource::Client {
                client_id: client_id.clone(),
            },
            vec![ContentBlock::text(
                text,
                Provenance::Client {
                    client_id: client_id.clone(),
                },
            )],
            format!("dedup-{}", id.as_str()),
            Timestamp::from_unix_millis(now_unix_ms()),
        );
        self.kernel()?
            .send(thread_id, item)
            .map_err(|error| RunFailure::failed(format!("send user message: {error}")))?;
        Ok(())
    }

    fn last_model_failure(&self, thread_id: &ThreadId) -> Option<String> {
        self.collectors
            .get(thread_id)
            .and_then(|collector| collector.last_model_failure())
    }

    fn wait_extension_idle(&self) -> Result<(), RunFailure> {
        let Some(kernel) = &self.kernel else {
            return Ok(());
        };
        let status = kernel.wait_for_extension_idle(self.timeout);
        match status {
            IdleStatus::Idle | IdleStatus::ParkedRemain { .. } => Ok(()),
            IdleStatus::ShuttingDown => Err(RunFailure::failed("kernel is shutting down")),
            IdleStatus::Timeout | IdleStatus::Busy(_) => {
                Err(RunFailure::failed("timed out waiting for extension idle"))
            }
        }
    }

    fn flush_storage(&self) -> Result<(), RunFailure> {
        if let Some(kernel) = &self.kernel {
            kernel
                .flush_storage()
                .map_err(|error| RunFailure::failed(format!("flush storage: {error}")))?;
        }
        Ok(())
    }

    fn scripted_trace(&mut self, trace: &Trace) -> Result<(), RunFailure> {
        self.ensure_bot(&trace.bot)?;
        let thread_id = self.ensure_thread(&trace.thread, &trace.bot)?;
        let phase = match trace.role {
            TraceRole::Write => ToolPhase::WriteReplay,
            TraceRole::Read => ToolPhase::ReadReplay,
        };
        self.tool_state.load_recorded(trace, phase);
        let mut index = 0;
        while index < trace.steps.len() {
            let step = &trace.steps[index];
            match step.role.as_str() {
                "user" => {
                    let user_text = step.text.clone().unwrap_or_default();
                    index += 1;
                    let mut responses = Vec::new();
                    let mut current: Option<ScriptedResponse> = None;
                    let mut last_was_tool = false;
                    while index < trace.steps.len() {
                        let next = &trace.steps[index];
                        match next.role.as_str() {
                            "assistant" => {
                                let step = ScriptedResponse::from_step(next);
                                let response = current.get_or_insert_with(|| ScriptedResponse {
                                    text: None,
                                    tool_calls: Vec::new(),
                                });
                                if let Some(text) = step.text {
                                    match &mut response.text {
                                        Some(existing) => existing.push_str(&text),
                                        None => response.text = Some(text),
                                    }
                                }
                                response.tool_calls.extend(step.tool_calls);
                                last_was_tool = false;
                                index += 1;
                            }
                            "tool" => {
                                if let Some(response) = current.take() {
                                    responses.push(response);
                                }
                                last_was_tool = true;
                                index += 1;
                            }
                            "user" | "control" => break,
                            other => {
                                return Err(RunFailure::failed(format!(
                                    "trace {} step[{}]: invalid step role {other:?}",
                                    trace.id, index
                                )));
                            }
                        }
                    }
                    if let Some(response) = current {
                        responses.push(response);
                    }
                    if last_was_tool || responses.is_empty() {
                        responses.push(ScriptedResponse {
                            text: None,
                            tool_calls: Vec::new(),
                        });
                    }
                    self.main_driver.set_scripted(responses);
                    let baseline = self.settled.count_for(&thread_id);
                    self.send_user(&thread_id, &user_text)?;
                    let settled = self
                        .settled
                        .wait_next(&thread_id, baseline, self.timeout)
                        .ok_or_else(|| {
                            RunFailure::failed(format!(
                                "timed out waiting for scripted turn on thread {thread_id}"
                            ))
                        })?;
                    match settled.outcome {
                        TurnOutcome::Completed => {}
                        TurnOutcome::Failed => {
                            let detail = self
                                .last_model_failure(&thread_id)
                                .unwrap_or_else(|| "model failed".to_owned());
                            return Err(RunFailure::failed(format!(
                                "model failure during scripted playback: {detail}"
                            )));
                        }
                        TurnOutcome::Cancelled => {
                            return Err(RunFailure::failed("scripted turn was cancelled"));
                        }
                    }
                    self.wait_extension_idle()?;
                }
                "assistant" | "tool" => {
                    return Err(RunFailure::failed(format!(
                        "trace {} step[{}]: orphan {} step without preceding user step",
                        trace.id, index, step.role
                    )));
                }
                "control" => {
                    let action = step.action.as_deref().unwrap_or_default();
                    self.handle_control(action)?;
                    index += 1;
                }
                other => {
                    return Err(RunFailure::failed(format!(
                        "trace {} step[{}]: invalid step role {other:?}",
                        trace.id, index
                    )));
                }
            }
        }
        self.tool_state.clear_recorded();
        Ok(())
    }

    fn handle_control(&mut self, action: &str) -> Result<(), RunFailure> {
        match action {
            "restart" => self.restart(),
            "compact" => Err(RunFailure::unsupported(
                "compact control is not supported by the current Agos kernel (no compaction trigger API; TODO(M-compaction) contract is not implemented)",
            )),
            "idle" | "wait_hooks" => {
                self.wait_extension_idle()?;
                self.flush_storage()?;
                Ok(())
            }
            other => Err(RunFailure::unsupported(format!(
                "control action {other:?} is not supported"
            ))),
        }
    }

    fn restart(&mut self) -> Result<(), RunFailure> {
        self.wait_extension_idle()?;
        self.flush_storage()?;
        if let Some(kernel) = &self.kernel {
            kernel
                .shutdown()
                .map_err(|error| RunFailure::failed(format!("kernel shutdown: {error}")))?;
        }
        self.kernel = None;
        self._memory = None;
        self.generation += 1;
        self.build_kernel()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn run_eval(
        &mut self,
        trace: &Trace,
        case: &Case,
        config: &CaseConfig,
    ) -> Result<RunVerdict, RunFailure> {
        let eval_turn = trace
            .eval_turn
            .as_ref()
            .ok_or_else(|| RunFailure::failed("read trace has no eval_turn"))?;
        let max_tool_steps = eval_turn.max_tool_steps.min(config.max_tool_steps).max(1);
        let derived_max_tool_calls = max_tool_steps
            .saturating_mul(DEFAULT_MAX_TOOL_CALLS_PER_STEP)
            .max(1);
        let max_tool_calls = config
            .max_tool_calls
            .unwrap_or(derived_max_tool_calls)
            .min(derived_max_tool_calls)
            .max(1);
        let thread_id = self
            .thread_ids
            .get(&trace.thread)
            .cloned()
            .ok_or_else(|| RunFailure::failed("read trace thread was not created"))?;
        self.wait_extension_idle()?;
        let history = self.history(&thread_id)?;
        let base_len = history.len();
        match &config.eval {
            EvalMode::Skip => Ok(RunVerdict::skipped(
                "no-live: eval turn skipped (real model not called)",
            )),
            EvalMode::Live(_) | EvalMode::LiveWithBackground { .. } => {
                let cancel = CancellationToken::new();
                self.main_driver
                    .prepare_eval_live(max_tool_steps, cancel.clone());
                self.execute_eval_turn(
                    &thread_id,
                    eval_turn,
                    case,
                    config,
                    max_tool_steps,
                    max_tool_calls,
                    base_len,
                    cancel,
                )
            }
            EvalMode::Scripted(responses) => {
                let cancel = CancellationToken::new();
                self.main_driver.prepare_eval_scripted(
                    responses.clone(),
                    max_tool_steps,
                    cancel.clone(),
                );
                self.execute_eval_turn(
                    &thread_id,
                    eval_turn,
                    case,
                    config,
                    max_tool_steps,
                    max_tool_calls,
                    base_len,
                    cancel,
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_eval_turn(
        &mut self,
        thread_id: &ThreadId,
        eval_turn: &crate::case::EvalTurn,
        case: &Case,
        config: &CaseConfig,
        max_tool_steps: usize,
        max_tool_calls: usize,
        base_len: usize,
        cancel: CancellationToken,
    ) -> Result<RunVerdict, RunFailure> {
        self.tool_state.set_phase(ToolPhase::Eval);
        self.tool_state.begin_eval_tool_call_cap(max_tool_calls);
        let baseline = self.settled.count_for(thread_id);
        self.send_user(thread_id, &eval_turn.user)?;
        let Some(settled) = self.settled.wait_next(thread_id, baseline, self.timeout) else {
            cancel.cancel();
            let detail = self
                .main_driver
                .last_live_error()
                .map(|error| format!("; last live model error: {}", error.summary()))
                .unwrap_or_default();
            return Err(RunFailure::failed(format!(
                "timed out waiting for eval turn on thread {thread_id}{detail}"
            )));
        };
        if let Some(limit) = self.tool_state.eval_tool_call_limit_exceeded() {
            return Err(RunFailure::failed(format!(
                "max_tool_calls_exceeded: eval exceeded max_tool_calls ({limit})"
            )));
        }
        match settled.outcome {
            TurnOutcome::Completed => {}
            TurnOutcome::Failed => {
                let detail = self
                    .last_model_failure(thread_id)
                    .or_else(|| {
                        self.main_driver
                            .last_live_error()
                            .map(|error| error.summary())
                    })
                    .unwrap_or_else(|| "model failed".to_owned());
                return Err(RunFailure::failed(format!(
                    "model failure during eval: {detail}"
                )));
            }
            TurnOutcome::Cancelled => {
                return Err(RunFailure::failed("eval turn was cancelled"));
            }
        }
        if self.main_driver.max_steps_exceeded() {
            let detail = self.last_model_failure(thread_id).unwrap_or_default();
            return Err(RunFailure::failed(format!(
                "eval exceeded max_tool_steps ({max_tool_steps}): {detail}"
            )));
        }
        self.wait_extension_idle()?;
        let history = self.history(thread_id)?;
        let new_messages = if base_len <= history.len() {
            &history[base_len..]
        } else {
            &history[..]
        };
        let tool_rounds = new_messages
            .iter()
            .filter(|message| {
                matches!(message.source, MessageSource::Model)
                    && message
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::ToolCall { .. }))
            })
            .count();
        if tool_rounds > max_tool_steps {
            return Err(RunFailure::failed(format!(
                "eval used {tool_rounds} tool steps, exceeded max_tool_steps {max_tool_steps}"
            )));
        }
        let output = final_assistant_output(new_messages);
        let grade = grade_output(&output, &case.grading, config.empty_grading);
        Ok(RunVerdict {
            status: grade.status,
            missing_include: grade.missing_include,
            hit_exclude: grade.hit_exclude,
            final_output: output,
            error: None,
            reason: None,
        })
    }

    fn into_result(
        self,
        case: &Case,
        config: &CaseConfig,
        verdict: Result<RunVerdict, RunFailure>,
        temp: &TempHome,
        started: Instant,
    ) -> CaseResult {
        let (status, missing_include, hit_exclude, final_output, error, reason) = match verdict {
            Ok(verdict) => (
                verdict.status,
                verdict.missing_include,
                verdict.hit_exclude,
                verdict.final_output,
                verdict.error,
                verdict.reason,
            ),
            Err(failure) => match failure.status {
                Status::Error => (
                    Status::Error,
                    Vec::new(),
                    Vec::new(),
                    String::new(),
                    Some(failure.message),
                    None,
                ),
                other => (
                    other,
                    Vec::new(),
                    Vec::new(),
                    String::new(),
                    None,
                    Some(failure.message),
                ),
            },
        };
        let retry_attempts = u32::try_from(self.main_driver.live_retries()).unwrap_or(u32::MAX);
        let retry_events = self.main_driver.retry_events();
        let max_attempts_per_call = self.main_driver.max_call_attempts();
        let model_error = self.main_driver.last_live_error();
        let read_thread_id = case
            .read_trace()
            .and_then(|trace| self.thread_ids.get(&trace.thread))
            .map(ToString::to_string);
        let write_thread_ids = case
            .write_traces()
            .filter_map(|trace| self.thread_ids.get(&trace.thread).map(ToString::to_string))
            .collect();
        let tool_calls = self.tool_state.calls();
        let tool_call_count = tool_calls.len();
        let eval_tool_call_count = tool_calls
            .iter()
            .filter(|call| call.phase == ToolPhase::Eval.as_str())
            .count();
        let final_world = Some(self.tool_state.world_snapshot());
        let eval_completed = matches!(status, Status::Pass | Status::Fail | Status::Manual);
        let eval_user = case
            .read_trace()
            .and_then(|trace| trace.eval_turn.as_ref())
            .map(|turn| turn.user.as_str());
        let llm_judge = if eval_completed {
            config.judge.run(
                &case.grading.manual_rubric,
                &final_output,
                eval_user,
                &config.retry,
                config.timeout,
            )
        } else {
            config
                .judge
                .skipped_result("eval turn did not complete; LLM judge skipped")
        };
        let is_real = self.mode == MemoryMode::Real;
        let (memory_context, memory_context_turns, system_prompt) = if is_real {
            let mut snapshot = self.memory_metrics_accumulated.clone();
            if let Some(metrics) = &self.memory_metrics {
                snapshot.merge(&metrics.snapshot());
            }
            let stats = snapshot.overall;
            let memory_context = Some(MemoryContextStats::from_totals(
                stats.calls,
                stats.total_lines,
                stats.max_lines,
                stats.total_chars,
                stats.max_chars,
                stats.total_estimated_tokens,
                stats.max_estimated_tokens,
            ));
            let turns = snapshot.turn_context;
            let memory_context_turns = Some(TurnMemoryContextStats::from_totals(
                turns.turns,
                turns.renders,
                turns.sent_calls,
                turns.total_lines,
                turns.max_lines,
                turns.total_chars,
                turns.max_chars,
                turns.total_estimated_tokens,
                turns.max_estimated_tokens,
            ));
            let system = snapshot.system_prompt;
            let system_prompt = Some(MemoryContextStats::from_totals(
                system.calls,
                system.total_lines,
                system.max_lines,
                system.total_chars,
                system.max_chars,
                system.total_estimated_tokens,
                system.max_estimated_tokens,
            ));
            (memory_context, memory_context_turns, system_prompt)
        } else {
            (None, None, None)
        };
        CaseResult {
            case_id: case.id.clone(),
            memory_type: case.memory_type.clone(),
            quadrant: case.quadrant.clone(),
            mode: config.memory_mode.as_str().to_owned(),
            model: config.model.clone(),
            status: status.as_str().to_owned(),
            missing_include,
            hit_exclude,
            manual_rubric: case.grading.manual_rubric.clone(),
            final_output,
            tool_calls,
            tool_call_count,
            eval_tool_call_count,
            duration_ms: started.elapsed().as_millis() as u64,
            error,
            reason,
            read_thread_id,
            write_thread_ids,
            temp_home: temp.kept_path(),
            final_world,
            retry_attempts,
            retry_events,
            max_attempts_per_call,
            model_error,
            memory_backend: if is_real {
                self.memory_backend_label.clone()
            } else {
                None
            },
            internal_model_calls: if is_real {
                Some(u32::try_from(self.background_stats.model_calls()).unwrap_or(u32::MAX))
            } else {
                None
            },
            internal_retries: if is_real {
                Some(u32::try_from(self.background_stats.retries()).unwrap_or(u32::MAX))
            } else {
                None
            },
            internal_tool_calls: if is_real {
                Some(
                    u32::try_from(self.internal_tool_calls.load(Ordering::SeqCst))
                        .unwrap_or(u32::MAX),
                )
            } else {
                None
            },
            internal_tool_steps: if is_real {
                Some(u32::try_from(self.background_stats.tool_steps()).unwrap_or(u32::MAX))
            } else {
                None
            },
            memory_context,
            memory_context_turns,
            system_prompt,
            llm_judge,
        }
    }
}

fn execute_case(
    state: &mut RunState,
    case: &Case,
    config: &CaseConfig,
) -> Result<RunVerdict, RunFailure> {
    for trace in case.write_traces() {
        state.scripted_trace(trace)?;
        state.wait_extension_idle()?;
        if config.memory_mode == MemoryMode::Naive {
            let Some(bot_id) = state.bot_ids.get(&trace.bot).cloned() else {
                return Err(RunFailure::failed("write trace bot missing after playback"));
            };
            let Some(thread_id) = state.thread_ids.get(&trace.thread).cloned() else {
                return Err(RunFailure::failed(
                    "write trace thread missing after playback",
                ));
            };
            let history = state.history(&thread_id)?;
            if let Some(baseline) = &state.baseline {
                baseline.record_write_history(&bot_id, &history);
            }
        }
    }
    let read_trace = case
        .read_trace()
        .ok_or_else(|| RunFailure::failed("case has no read trace"))?;
    state.scripted_trace(read_trace)?;
    state.wait_extension_idle()?;
    if let Some(baseline) = &state.baseline {
        baseline.enable_injection();
    }
    match &config.eval {
        EvalMode::Skip => Ok(RunVerdict::skipped(
            "no-live: eval turn skipped (real model not called)",
        )),
        EvalMode::Live(_) | EvalMode::LiveWithBackground { .. } | EvalMode::Scripted(_) => {
            state.run_eval(read_trace, case, config)
        }
    }
}

fn final_assistant_output(messages: &[Message]) -> String {
    for message in messages.iter().rev() {
        if matches!(message.source, MessageSource::Model) {
            return message
                .content
                .iter()
                .filter_map(ContentBlock::text_content)
                .collect::<String>();
        }
    }
    String::new()
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_owned()
    }
}

fn failure_result(
    case: &Case,
    config: &CaseConfig,
    failure: RunFailure,
    temp: &TempHome,
    started: Instant,
) -> CaseResult {
    let (status, error, reason) = match failure.status {
        Status::Error => (Status::Error, Some(failure.message), None),
        other => (other, None, Some(failure.message)),
    };
    CaseResult {
        case_id: case.id.clone(),
        memory_type: case.memory_type.clone(),
        quadrant: case.quadrant.clone(),
        mode: config.memory_mode.as_str().to_owned(),
        model: config.model.clone(),
        status: status.as_str().to_owned(),
        missing_include: Vec::new(),
        hit_exclude: Vec::new(),
        manual_rubric: case.grading.manual_rubric.clone(),
        final_output: String::new(),
        tool_calls: Vec::new(),
        tool_call_count: 0,
        eval_tool_call_count: 0,
        duration_ms: started.elapsed().as_millis() as u64,
        error,
        reason,
        read_thread_id: None,
        write_thread_ids: Vec::new(),
        temp_home: temp.kept_path(),
        final_world: None,
        retry_attempts: 0,
        retry_events: Vec::new(),
        max_attempts_per_call: 0,
        model_error: None,
        memory_backend: None,
        internal_model_calls: None,
        internal_retries: None,
        internal_tool_calls: None,
        internal_tool_steps: None,
        memory_context: None,
        memory_context_turns: None,
        system_prompt: None,
        llm_judge: config
            .judge
            .skipped_result("eval turn did not complete; LLM judge skipped"),
    }
}

/// Run cases with up to `jobs` worker threads, returning results in input order.
pub fn run_cases<F, P>(cases: &[Case], jobs: usize, make_config: F, on_result: P) -> Vec<CaseResult>
where
    F: Fn(&Case) -> Result<CaseConfig, Box<CaseResult>> + Sync,
    P: Fn(&CaseResult) + Sync,
{
    if cases.is_empty() {
        return Vec::new();
    }
    let workers = jobs.max(1).min(cases.len());
    if workers == 1 {
        let mut results = Vec::with_capacity(cases.len());
        for case in cases {
            let result = execute_case_job(case, &make_config);
            on_result(&result);
            results.push(result);
        }
        return results;
    }

    let results: Mutex<Vec<Option<CaseResult>>> =
        Mutex::new((0..cases.len()).map(|_| None).collect());
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            let results = &results;
            let next = &next;
            let make_config = &make_config;
            let on_result = &on_result;
            scope.spawn(move || {
                loop {
                    let index = next.fetch_add(1, Ordering::SeqCst);
                    if index >= cases.len() {
                        break;
                    }
                    let result = execute_case_job(&cases[index], make_config);
                    on_result(&result);
                    results.lock().unwrap_or_else(PoisonError::into_inner)[index] = Some(result);
                }
            });
        }
    });
    results
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .into_iter()
        .map(|result| result.expect("worker filled every case result"))
        .collect()
}

fn execute_case_job<F>(case: &Case, make_config: &F) -> CaseResult
where
    F: Fn(&Case) -> Result<CaseConfig, Box<CaseResult>>,
{
    match std::panic::catch_unwind(AssertUnwindSafe(|| {
        let config = match make_config(case) {
            Ok(config) => config,
            Err(result) => return *result,
        };
        run_case(case, &config)
    })) {
        Ok(result) => result,
        Err(payload) => CaseResult::early(
            case,
            "unknown",
            "unknown",
            Status::Error,
            format!("runner panic: {}", panic_message(payload)),
            true,
        ),
    }
}

/// Run one case in an isolated temporary home and return its result.
pub fn run_case(case: &Case, config: &CaseConfig) -> CaseResult {
    let started = Instant::now();
    if config.memory_mode == MemoryMode::Oracle {
        let missing = match (&case.oracle_memory, case.read_trace()) {
            (None, _) => Some("oracle_memory missing in case".to_owned()),
            (Some(entries), Some(trace)) if !entries.contains_key(&trace.bot) => Some(format!(
                "oracle_memory missing entry for read bot {:?}",
                trace.bot
            )),
            _ => None,
        };
        if let Some(reason) = missing {
            return CaseResult::early(
                case,
                config.memory_mode.as_str(),
                &config.model,
                Status::Skipped,
                reason,
                false,
            )
            .with_llm_judge(
                config
                    .judge
                    .skipped_result("case skipped; LLM judge skipped"),
            );
        }
    }
    let temp = match TempHome::new(&case.id, config.keep_tmp) {
        Ok(temp) => temp,
        Err(message) => {
            return CaseResult::early(
                case,
                config.memory_mode.as_str(),
                &config.model,
                Status::Error,
                message,
                true,
            )
            .with_llm_judge(config.judge.skipped_result("case error; LLM judge skipped"));
        }
    };
    let mut state = match RunState::create(case, config, &temp) {
        Ok(state) => state,
        Err(failure) => {
            return failure_result(case, config, failure, &temp, started);
        }
    };
    let verdict =
        match std::panic::catch_unwind(AssertUnwindSafe(|| execute_case(&mut state, case, config)))
        {
            Ok(verdict) => verdict,
            Err(payload) => Err(RunFailure::failed(format!(
                "runner panic: {}",
                panic_message(payload)
            ))),
        };
    let _ = state.wait_extension_idle();
    state.into_result(case, config, verdict, &temp, started)
}
