//! Thin P1a plugin adapter wrapping the existing ToolRuntime legacy hooks.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/tools.md

use crate::runtime::ToolRuntime;
use crate::unavailable::core_state_for_unavailable_block;
use agos_domain::{
    BotId, CoreThreadState, JsonValue, LogicalHistory, Message, PluginId, PluginVersion,
    RootTurnKey, SpecialKind, SpecialPayload, ThreadId, Timestamp, ToolCallId,
};
use agos_model::SystemSection;
use agos_plugin::{
    BotDeleteCtx, BotPlugin, BotStartupCtx, Capability, CoreBlockProposal, HookOutcome,
    PluginBlockDraft, PluginError, PluginFactory, PluginHost, PluginManifest, PluginOpenCtx,
    PluginOpenError, ProposalSet, ShutdownCtx, ShutdownReason, ThreadHookCtx, ThreadHookMask,
    ThreadHookRegistrar, ThreadHookStage, ThreadLifecycleCtx, ThreadLifecycleEvent,
};
use agos_thread::{
    BusySnapshot, ContextHook, ExtError, ExtensionRuntime, IdleStatus, LedgerSource,
    LifecycleObserver, OpaqueRow, RestoreCtx, SpecialBoundary, TaskContext, ThreadInfoView,
    ToolSource, WakeCtx, WorkCounts,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

const TOOLS_MASK: &[ThreadHookStage] = &[
    ThreadHookStage::FirstModelRequest,
    ThreadHookStage::ForkInit,
    ThreadHookStage::RestartRecovery,
    ThreadHookStage::TurnSettled,
    ThreadHookStage::ThreadClosed,
    ThreadHookStage::InboxDelivered,
];

fn manifest() -> PluginManifest {
    PluginManifest::new(
        PluginId::new("tools").expect("valid tools plugin id"),
        PluginVersion::new(1, 0, 0),
        BTreeSet::from([
            Capability::ToolProvider,
            Capability::SpecialBlocks,
            Capability::ThreadHooks,
            Capability::InternalTasks,
            Capability::BackgroundWork,
            Capability::BotData,
        ]),
        BTreeSet::from([SpecialKind::ToolUnavailable]),
    )
}

/// Compiled plugin factory wrapping one shared legacy `ToolRuntime`.
pub struct ToolsPluginFactory {
    runtime: Arc<ToolRuntime>,
}

impl ToolsPluginFactory {
    /// Construct the factory over an existing runtime.
    pub fn new(runtime: Arc<ToolRuntime>) -> Self {
        Self { runtime }
    }

    /// Arc-wrapped factory for registry construction.
    pub fn shared(runtime: Arc<ToolRuntime>) -> Arc<dyn PluginFactory> {
        Arc::new(Self { runtime })
    }
}

impl PluginFactory for ToolsPluginFactory {
    fn manifest(&self) -> PluginManifest {
        manifest()
    }

    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError> {
        agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
    }

    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
        Ok(Arc::new(ToolsPlugin {
            manifest: manifest(),
            runtime: Arc::clone(&self.runtime),
            host: ctx.host,
        }))
    }
}

struct HostLedger {
    host: Arc<dyn PluginHost>,
}

impl LedgerSource for HostLedger {
    fn load_rows(
        &self,
        _bot: &BotId,
        thread: &ThreadId,
        _extension: &str,
    ) -> Result<Vec<OpaqueRow>, ExtError> {
        self.host
            .ledger_rows(thread)
            .map_err(|error| ExtError::new(error.to_string()))
    }
}

struct ToolsPlugin {
    manifest: PluginManifest,
    runtime: Arc<ToolRuntime>,
    host: Arc<dyn PluginHost>,
}

fn previous_tool_unavailable(
    history: &LogicalHistory,
) -> Option<agos_domain::CoreToolUnavailableState> {
    let messages: Vec<&Message> = history.iter_messages().collect();
    for message in messages.into_iter().rev() {
        for block in &message.content {
            if let agos_domain::ContentBlock::Special(special) = block
                && let SpecialPayload::ToolUnavailable(payload) = &special.payload
            {
                return Some(core_state_for_unavailable_block(history, payload));
            }
        }
    }
    None
}

fn placeholder_message_id() -> agos_domain::MessageId {
    agos_domain::MessageId::parse("msg_01800000-0000-7000-8000-000000000000")
        .expect("fixed placeholder message id")
}

fn wake_ctx<'a>(ctx: &'a ThreadHookCtx<'a>, history: &'a LogicalHistory) -> WakeCtx {
    WakeCtx {
        bot_id: ctx.thread.bot_id.clone(),
        thread_id: ctx.thread.thread_id.clone(),
        root: ctx.root.cloned().unwrap_or_else(|| RootTurnKey {
            thread_id: ctx.thread.thread_id.clone(),
            trigger_message_id: ctx
                .trigger_message_id
                .cloned()
                .unwrap_or_else(placeholder_message_id),
        }),
        trigger_message_id: ctx
            .trigger_message_id
            .cloned()
            .unwrap_or_else(placeholder_message_id),
        task_tag: ctx.thread.task_tag.clone(),
        task_context: (*ctx.task_context).clone(),
        history: history.clone(),
        delivered_message_ids: ctx.delivered_message_ids.to_vec(),
        core_state: CoreThreadState {
            tool_unavailable: previous_tool_unavailable(history),
            ..CoreThreadState::default()
        },
    }
}

impl ToolsPlugin {
    fn call_proposals(&self, boundary: SpecialBoundary, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        let history = ctx.history.clone();
        let wake = wake_ctx(ctx, &history);
        let hook: &dyn ContextHook = self.runtime.as_ref();
        let proposals = hook.special_proposals(&wake, boundary);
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
}

impl BotPlugin for ToolsPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        Some(Arc::clone(&self.runtime) as Arc<dyn ToolSource>)
    }

    fn on_thread_lifecycle(
        &self,
        _ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        reg.register(ThreadHookMask::from_stages(TOOLS_MASK.iter().copied()))
    }

    fn on_thread_hook(&self, ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        match ctx.stage {
            ThreadHookStage::FirstModelRequest => {
                self.call_proposals(SpecialBoundary::FirstModelRequest, ctx)
            }
            ThreadHookStage::ForkInit => self.call_proposals(SpecialBoundary::ForkInit, ctx),
            ThreadHookStage::RestartRecovery => {
                self.call_proposals(SpecialBoundary::RestartRecovery, ctx)
            }
            ThreadHookStage::TurnSettled => {
                let observer: &dyn LifecycleObserver = self.runtime.as_ref();
                if let Some(settled) = ctx.turn_settled {
                    observer.on_turn_settled(settled);
                }
                HookOutcome::Observed
            }
            ThreadHookStage::ThreadClosed => {
                let observer: &dyn LifecycleObserver = self.runtime.as_ref();
                observer.on_thread_closed(&ctx.thread.bot_id, &ctx.thread.thread_id);
                HookOutcome::Observed
            }
            ThreadHookStage::InboxDelivered => {
                let observer: &dyn LifecycleObserver = self.runtime.as_ref();
                if let Some(inbox_id) = ctx.trigger_message_id {
                    observer.on_inbox_delivered(
                        &ctx.thread.bot_id,
                        &ctx.thread.thread_id,
                        inbox_id,
                    );
                }
                HookOutcome::Observed
            }
            _ => HookOutcome::Empty,
        }
    }

    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError> {
        let threads = ctx.host.list_threads().map_err(|error| {
            PluginError::new(agos_plugin::PluginErrorKind::OpenFailed, error.to_string())
        })?;
        let ledger: Arc<dyn LedgerSource> = Arc::new(HostLedger {
            host: Arc::clone(&ctx.host),
        });
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        for info in threads {
            let restore = RestoreCtx {
                bot_id: info.bot_id.clone(),
                thread_id: info.thread_id.clone(),
                head_segment_id: None,
                fork: info.fork_restore.clone(),
                ledger: Some(Arc::clone(&ledger)),
            };
            runtime.restore_thread(&restore).map_err(|error| {
                PluginError::new(
                    agos_plugin::PluginErrorKind::LifecycleFailed,
                    error.to_string(),
                )
            })?;
        }
        Ok(())
    }

    fn on_bot_deleted(&self, ctx: &BotDeleteCtx) {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        let _ = runtime.bot_deleted(&ctx.bot_id);
    }

    fn shutdown(&self, ctx: &ShutdownCtx) -> Result<(), PluginError> {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        match ctx.reason {
            ShutdownReason::ServiceShutdown => runtime.shutdown().map_err(|error| {
                PluginError::new(
                    agos_plugin::PluginErrorKind::LifecycleFailed,
                    error.to_string(),
                )
            }),
            ShutdownReason::PluginUnregistered | ShutdownReason::BotDeleted => {
                let _ = runtime.bot_deleted(&ctx.bot_id);
                Ok(())
            }
        }
    }

    fn busy_snapshot(&self) -> BusySnapshot {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        runtime.busy_snapshot()
    }

    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        runtime.wait_idle(timeout)
    }

    fn work_counts(&self) -> WorkCounts {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        runtime.work_counts()
    }

    fn background_thread(&self, thread_id: &ThreadId) -> Vec<ToolCallId> {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        runtime.background_thread(thread_id)
    }

    fn cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        runtime.cancel_thread_work(thread_id, reason, wake)
    }

    fn converge_closed_threads(&self, closed: &[ThreadId]) -> Result<(), PluginError> {
        let runtime: &dyn ExtensionRuntime = self.runtime.as_ref();
        runtime.converge_closed_threads(closed).map_err(|error| {
            PluginError::new(
                agos_plugin::PluginErrorKind::LifecycleFailed,
                error.to_string(),
            )
        })
    }
}

// Keep the host field used for diagnostics/debug without exposing it.
impl ToolsPlugin {
    #[allow(dead_code)]
    fn host_bot(&self) -> &BotId {
        self.host.bot_id()
    }
}

#[allow(dead_code)]
fn _unused(
    _: Option<SystemSection>,
    _: Option<ThreadInfoView>,
    _: Option<ThreadLifecycleEvent>,
    _: Option<TaskContext>,
    _: Option<Message>,
    _: Option<Timestamp>,
) {
}
