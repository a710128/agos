//! Thin P1a plugin adapter wrapping the existing legacy `MemorySubsystem` hooks.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/memory-retrieval.md

use crate::MemorySubsystem;
use agos_domain::{
    BotId, BotPluginRegistration, HistoryPage, HistoryQuery, JsonValue, MessageId, PluginId,
    PluginVersion, RootTurnKey, SpecialKind, ThreadId, ThreadOrigin, Timestamp,
};
use agos_model::SystemSection;
use agos_plugin::{
    BotDeleteCtx, BotPlugin, BotStartupCtx, Capability, CoreBlockProposal, HookOutcome,
    PluginBlockDraft, PluginDiagnostic, PluginError, PluginErrorKind, PluginFactory, PluginHost,
    PluginManifest, PluginOpenCtx, PluginOpenError, PluginOpenMode, ProposalSet, ShutdownCtx,
    ShutdownReason, ThreadHookCtx, ThreadHookMask, ThreadHookRegistrar, ThreadHookStage,
    ThreadLifecycleCtx, ThreadLifecycleEvent,
};
use agos_thread::{
    BusySnapshot, ContextHook, Durability, ExtError, ExtensionRuntime, ForkError, ForkOptions,
    ForkPoint, GateDecision, HistoryError, HookHost, IdleStatus, LifecycleObserver, Ownership,
    PreResponseCtx, PreResponseGate, SpecialBoundary, TaskBudgets, TaskContext, ThreadCommand,
    ThreadHost, ThreadInfoView, TimerGuard, TimerKey, ToolPolicy, ToolSource, WaitOutcome, WakeCtx,
    WorkCounts,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn placeholder_thread() -> ThreadId {
    ThreadId::parse("thr_01800000-0000-7000-8000-000000000000").expect("fixed thread id")
}

fn placeholder_message() -> MessageId {
    MessageId::parse("msg_01800000-0000-7000-8000-000000000000").expect("fixed message id")
}

fn manifest() -> PluginManifest {
    PluginManifest::new(
        PluginId::new("memory").expect("valid memory plugin id"),
        PluginVersion::new(1, 0, 0),
        BTreeSet::from([
            Capability::SystemPrompt,
            Capability::ToolProvider,
            Capability::SpecialBlocks,
            Capability::ThreadHooks,
            Capability::PreResponseGate,
            Capability::InternalTasks,
            Capability::BackgroundWork,
            Capability::BotData,
        ]),
        BTreeSet::from([SpecialKind::MemoryContext, SpecialKind::MemoryChange]),
    )
}

/// Default registration helper for the memory adapter.
pub fn default_memory_registration() -> BotPluginRegistration {
    BotPluginRegistration::new(
        PluginId::new("memory").expect("valid memory plugin id"),
        PluginVersion::new(1, 0, 0),
        JsonValue::Object(Default::default()),
    )
}

/// Compiled plugin factory wrapping one shared legacy `MemorySubsystem`.
pub struct MemoryPluginFactory {
    memory: Arc<MemorySubsystem>,
}

impl MemoryPluginFactory {
    /// Construct the factory over an existing subsystem.
    pub fn new(memory: Arc<MemorySubsystem>) -> Self {
        Self { memory }
    }

    /// Arc-wrapped factory for registry construction.
    pub fn shared(memory: Arc<MemorySubsystem>) -> Arc<dyn PluginFactory> {
        Arc::new(Self { memory })
    }
}

impl PluginFactory for MemoryPluginFactory {
    fn manifest(&self) -> PluginManifest {
        manifest()
    }

    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)?;
        match config {
            JsonValue::Null | JsonValue::Object(_) => Ok(()),
            _ => Err(PluginError::invalid_config(
                "memory plugin config must be a JSON object",
            )),
        }
    }

    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        let context_hooks = self.memory.context_hooks();
        let tool_sources = self.memory.tool_hooks();
        let lifecycle_hooks = self.memory.lifecycle_hooks();
        let gates = self.memory.pre_response_gate();
        let runtime = self.memory.runtime();
        let mode = ctx.mode;
        // Open the Bot memory slot now so corrupt/old business data degrades only
        // this plugin instead of failing the core or peer plugins.
        let runtime_hook: &dyn ExtensionRuntime = runtime.as_ref();
        if let Err(error) = runtime_hook.bot_created(&ctx.bot_id) {
            return Err(PluginOpenError::Degraded(PluginError::new(
                PluginErrorKind::OpenFailed,
                error.to_string(),
            )));
        }
        Ok(Arc::new(MemoryPlugin {
            manifest: manifest(),
            bot_id: ctx.bot_id,
            mode,
            context_hooks,
            tool_source: tool_sources.into_iter().next(),
            lifecycle_hooks,
            gates,
            runtime,
            degraded: false,
        }))
    }
}

struct MemoryPlugin {
    manifest: PluginManifest,
    bot_id: BotId,
    mode: PluginOpenMode,
    context_hooks: Vec<Arc<dyn ContextHook>>,
    tool_source: Option<Arc<dyn ToolSource>>,
    lifecycle_hooks: Vec<Arc<dyn LifecycleObserver>>,
    gates: Vec<Arc<dyn PreResponseGate>>,
    runtime: Arc<dyn ExtensionRuntime>,
    degraded: bool,
}

struct GateHost<'a> {
    host: &'a dyn PluginHost,
}

impl ThreadHost for GateHost<'_> {
    fn submit_lane(&self, _thread: ThreadId, _cmd: ThreadCommand) {}
    fn spawn_blocking(&self, _job: agos_thread::BoxedTask) {}
    fn schedule_timer(&self, key: TimerKey, _at: Instant) -> TimerGuard {
        TimerGuard::new(key)
    }
    fn request_wake(&self, _thread: ThreadId) {}
    fn slot_released(&self, _thread: ThreadId) {}
    fn begin_wait(
        &self,
        _parent: ThreadId,
        _child: ThreadId,
        _call: agos_domain::ToolCallId,
    ) -> WaitOutcome {
        WaitOutcome::Rejected {
            reason: "plugin gate host has no scheduling".to_owned(),
        }
    }
    fn end_wait(&self, _parent: ThreadId, _child: ThreadId, _call: agos_domain::ToolCallId) {}
    fn schedule_retry(&self, _thread: ThreadId, _at: Instant) {}
    fn fork_from_point(
        &self,
        _point: ForkPoint,
        _opts: ForkOptions,
    ) -> Result<ThreadId, ForkError> {
        Err(ForkError::Internal(
            "plugin gate host has no fork port".to_owned(),
        ))
    }
    fn history(&self, _q: HistoryQuery) -> Result<HistoryPage, HistoryError> {
        Err(HistoryError::Unavailable(
            "plugin gate host has no history".to_owned(),
        ))
    }
    fn ids(&self) -> &dyn agos_domain::IdGenerator {
        self.host.ids()
    }
    fn now(&self) -> Timestamp {
        self.host.now()
    }
}

impl MemoryPlugin {
    fn wake_ctx(&self, ctx: &ThreadHookCtx<'_>) -> WakeCtx {
        WakeCtx {
            bot_id: ctx.thread.bot_id.clone(),
            thread_id: ctx.thread.thread_id.clone(),
            root: ctx.root.cloned().unwrap_or_else(|| RootTurnKey {
                thread_id: ctx.thread.thread_id.clone(),
                trigger_message_id: ctx
                    .trigger_message_id
                    .cloned()
                    .unwrap_or_else(placeholder_message),
            }),
            trigger_message_id: ctx
                .trigger_message_id
                .cloned()
                .unwrap_or_else(placeholder_message),
            task_tag: ctx.thread.task_tag.clone(),
            task_context: (*ctx.task_context).clone(),
            history: ctx.history.clone(),
            delivered_message_ids: ctx.delivered_message_ids.to_vec(),
            core_state: agos_domain::CoreThreadState::default(),
        }
    }

    fn call_proposals(&self, boundary: SpecialBoundary, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        let wake = self.wake_ctx(ctx);
        let mut core_blocks = Vec::new();
        for hook in &self.context_hooks {
            for proposal in hook.special_proposals(&wake, boundary) {
                core_blocks.push(CoreBlockProposal {
                    source: proposal.source,
                    provenance: proposal.provenance,
                    payload: proposal.payload,
                });
            }
        }
        if core_blocks.is_empty() {
            HookOutcome::Empty
        } else {
            HookOutcome::Propose(ProposalSet {
                blocks: Vec::<PluginBlockDraft>::new(),
                core_blocks,
            })
        }
    }
}

impl BotPlugin for MemoryPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn system_sections(&self) -> Vec<SystemSection> {
        self.system_sections_for_history(&agos_domain::LogicalHistory::from_head(None))
    }

    fn system_sections_for_history(
        &self,
        history: &agos_domain::LogicalHistory,
    ) -> Vec<SystemSection> {
        let task_context = TaskContext {
            bot_id: self.bot_id.clone(),
            thread_id: placeholder_thread(),
            origin: ThreadOrigin::User,
            base_priority: 128,
            durability: Durability::Durable,
            ownership: Ownership::BotRootDetached,
            tool_policy: ToolPolicy::All,
            task_tag: None,
            budgets: TaskBudgets::default(),
        };
        let wake = WakeCtx {
            bot_id: self.bot_id.clone(),
            thread_id: placeholder_thread(),
            root: RootTurnKey {
                thread_id: placeholder_thread(),
                trigger_message_id: placeholder_message(),
            },
            trigger_message_id: placeholder_message(),
            task_tag: None,
            task_context,
            history: history.clone(),
            delivered_message_ids: Vec::new(),
            core_state: agos_domain::CoreThreadState::default(),
        };
        self.context_hooks
            .iter()
            .flat_map(|hook| hook.system_sections(&wake))
            .collect()
    }

    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        self.tool_source.clone()
    }

    fn on_thread_lifecycle(
        &self,
        ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        for hook in &self.context_hooks {
            hook.on_legacy_thread_lifecycle(ctx.event, &ctx.thread);
        }
        let mut mask = ThreadHookMask::from_stages([
            ThreadHookStage::TurnSettled,
            ThreadHookStage::ThreadClosed,
        ]);
        if ctx.thread.is_user_thread() {
            mask.insert(ThreadHookStage::WakeSync);
            mask.insert(ThreadHookStage::FirstModelRequest);
            mask.insert(ThreadHookStage::PreResponseGate);
        }
        reg.register(mask)
    }

    fn on_thread_hook(&self, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        match ctx.stage {
            ThreadHookStage::WakeSync => self.call_proposals(SpecialBoundary::WakeSync, ctx),
            ThreadHookStage::FirstModelRequest => {
                self.call_proposals(SpecialBoundary::FirstModelRequest, ctx)
            }
            ThreadHookStage::PreResponseGate => {
                let root = ctx.root.cloned().unwrap_or_else(|| RootTurnKey {
                    thread_id: ctx.thread.thread_id.clone(),
                    trigger_message_id: ctx
                        .trigger_message_id
                        .cloned()
                        .unwrap_or_else(placeholder_message),
                });
                let pre = PreResponseCtx {
                    bot_id: ctx.thread.bot_id.clone(),
                    thread_id: ctx.thread.thread_id.clone(),
                    root,
                    origin: ctx.thread.origin,
                    task_tag: ctx.thread.task_tag.clone(),
                    now: ctx.now,
                    pending_inbox_ids: ctx.trigger_messages.iter().map(|m| m.id.clone()).collect(),
                    trigger_messages: ctx.trigger_messages.to_vec(),
                };
                let host = GateHost { host: ctx.host };
                for gate in &self.gates {
                    match gate.prepare_turn(&pre, &host) {
                        GateDecision::Proceed => {}
                        GateDecision::Pending(gate_id) => {
                            return HookOutcome::Gate(
                                agos_thread::plugin_hooks::PluginGateDecision::Pending(gate_id),
                            );
                        }
                    }
                }
                HookOutcome::Gate(agos_thread::plugin_hooks::PluginGateDecision::Proceed)
            }
            ThreadHookStage::TurnSettled => {
                if let Some(settled) = ctx.turn_settled {
                    for hook in &self.lifecycle_hooks {
                        hook.on_turn_settled(settled);
                    }
                }
                HookOutcome::Observed
            }
            ThreadHookStage::ThreadClosed => {
                for hook in &self.lifecycle_hooks {
                    hook.on_thread_closed(&ctx.thread.bot_id, &ctx.thread.thread_id);
                }
                HookOutcome::Observed
            }
            ThreadHookStage::InboxDelivered => {
                if let Some(inbox_id) = ctx.trigger_message_id {
                    for hook in &self.lifecycle_hooks {
                        hook.on_inbox_delivered(
                            &ctx.thread.bot_id,
                            &ctx.thread.thread_id,
                            inbox_id,
                        );
                    }
                }
                HookOutcome::Observed
            }
            _ => HookOutcome::Empty,
        }
    }

    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError> {
        if self.degraded || self.mode == PluginOpenMode::Create {
            return Ok(());
        }
        if let Err(error) = self.runtime.startup(std::slice::from_ref(&self.bot_id)) {
            ctx.host.diagnostics(PluginDiagnostic::new(
                self.manifest.id.clone(),
                format!("memory startup degraded: {error}"),
            ));
        }
        Ok(())
    }

    fn on_bot_deleted(&self, ctx: &BotDeleteCtx) {
        let _ = self.runtime.bot_deleted(&ctx.bot_id);
    }

    fn shutdown(&self, ctx: &ShutdownCtx) -> Result<(), PluginError> {
        match ctx.reason {
            ShutdownReason::ServiceShutdown => self.runtime.shutdown().map_err(|error| {
                PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
            }),
            ShutdownReason::PluginUnregistered | ShutdownReason::BotDeleted => {
                let _ = self.runtime.bot_deleted(&self.bot_id);
                Ok(())
            }
        }
    }

    fn busy_snapshot(&self) -> BusySnapshot {
        self.runtime.busy_snapshot()
    }

    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        self.runtime.wait_idle(timeout)
    }

    fn work_counts(&self) -> WorkCounts {
        self.runtime.work_counts()
    }

    fn converge_closed_threads(&self, closed: &[ThreadId]) -> Result<(), PluginError> {
        self.runtime
            .converge_closed_threads(closed)
            .map_err(|error| PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string()))
    }
}

#[allow(dead_code)]
fn _unused(
    _: Option<&dyn HookHost>,
    _: Option<ExtError>,
    _: Option<ThreadInfoView>,
    _: Option<ThreadLifecycleEvent>,
) {
}
