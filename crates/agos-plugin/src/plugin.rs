//! Compiled plugin factory and per-Bot `BotPlugin` trait.

use crate::host::PluginHost;
use crate::manifest::{PluginManifest, PluginOpenCtx, PluginOpenError};
use agos_domain::{
    BotId, ForkRestore, JsonValue, LogicalHistory, Message, MessageId, RootTurnKey, Timestamp,
    ToolCallId, TurnSettled,
};
use agos_model::SystemSection;
use agos_thread::plugin_hooks::{
    HookOutcome, PluginError, ThreadHookMask, ThreadHookStage, ThreadInfoView, ThreadLifecycleEvent,
};
use agos_thread::{BusySnapshot, IdleStatus, TaskContext, ToolSource, WorkCounts};
use std::sync::Arc;
use std::time::Duration;

/// Trait implemented by a compiled plugin factory registered in [`crate::PluginRegistry`].
pub trait PluginFactory: Send + Sync {
    /// Static manifest describing identity, version, capabilities, and allowed core blocks.
    fn manifest(&self) -> PluginManifest;
    /// Validate one candidate config without side effects.
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError>;
    /// Open one independent plugin instance for one Bot.
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError>;
}

/// Per-thread hook registrar passed to `BotPlugin::on_thread_lifecycle`.
pub trait ThreadHookRegistrar {
    /// Register stages for the current plugin on the current thread.
    fn register(&mut self, stages: ThreadHookMask) -> Result<(), PluginError>;
    /// Unregister stages for the current plugin on the current thread.
    fn unregister(&mut self, stages: ThreadHookMask) -> Result<(), PluginError>;
}

/// Context passed to `BotPlugin::on_thread_lifecycle`.
pub struct ThreadLifecycleCtx {
    /// Lifecycle event kind.
    pub event: ThreadLifecycleEvent,
    /// Thread metadata of the target thread.
    pub thread: ThreadInfoView,
    /// Source thread metadata for forks.
    pub source: Option<ThreadInfoView>,
    /// Read-only fork point summary for `Forking`.
    pub fork_point: Option<agos_thread::plugin_hooks::ForkPointView>,
    /// Fork restore metadata for restored forks.
    pub fork_restore: Option<ForkRestore>,
    /// Per-plugin controlled host.
    pub host: Arc<dyn PluginHost>,
    /// Injected timestamp.
    pub now: Timestamp,
}

impl std::fmt::Debug for ThreadLifecycleCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreadLifecycleCtx")
            .field("event", &self.event)
            .field("thread", &self.thread)
            .field("source", &self.source)
            .field("fork_point", &self.fork_point)
            .field("fork_restore", &self.fork_restore)
            .field("now", &self.now)
            .finish()
    }
}

/// Read-only hook invocation context passed to `BotPlugin::on_thread_hook`.
pub struct ThreadHookCtx<'a> {
    /// Hook stage being invoked.
    pub stage: ThreadHookStage,
    /// Immutable thread metadata view.
    pub thread: &'a ThreadInfoView,
    /// Active root turn key, if any.
    pub root: Option<&'a RootTurnKey>,
    /// Trigger message identifier, if any.
    pub trigger_message_id: Option<&'a MessageId>,
    /// Frozen logical history snapshot.
    pub history: &'a LogicalHistory,
    /// Message ids delivered in this boundary batch.
    pub delivered_message_ids: &'a [MessageId],
    /// Task context snapshot.
    pub task_context: &'a TaskContext,
    /// Controlled host for this plugin.
    pub host: &'a dyn PluginHost,
    /// Injected timestamp.
    pub now: Timestamp,
    /// Terminal turn settlement passed to the TurnSettled observation hook.
    pub turn_settled: Option<&'a TurnSettled>,
    /// Inbox trigger messages passed to the pre-response gate boundary.
    pub trigger_messages: &'a [Message],
}

impl std::fmt::Debug for ThreadHookCtx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreadHookCtx")
            .field("stage", &self.stage)
            .field("thread", self.thread)
            .field("root", &self.root)
            .field("trigger_message_id", &self.trigger_message_id)
            .field("delivered_message_ids", &self.delivered_message_ids)
            .field("now", &self.now)
            .finish()
    }
}

/// Context passed to `BotPlugin::startup`.
pub struct BotStartupCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Per-plugin controlled host.
    pub host: Arc<dyn PluginHost>,
    /// Injected timestamp.
    pub now: Timestamp,
}

/// Context passed to `BotPlugin::on_bot_deleted`.
pub struct BotDeleteCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Per-plugin controlled host.
    pub host: Arc<dyn PluginHost>,
}

/// Reason a plugin instance is shutting down.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShutdownReason {
    /// Dynamic unregistration on an Active Bot.
    PluginUnregistered,
    /// Bot deletion lifecycle.
    BotDeleted,
    /// Service shutdown.
    ServiceShutdown,
}

impl ShutdownReason {
    /// Stable token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PluginUnregistered => "plugin_unregistered",
            Self::BotDeleted => "bot_deleted",
            Self::ServiceShutdown => "service_shutdown",
        }
    }
}

/// Context passed to `BotPlugin::shutdown`.
pub struct ShutdownCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Per-plugin controlled host.
    pub host: Arc<dyn PluginHost>,
    /// Shutdown reason.
    pub reason: ShutdownReason,
}

/// Per-Bot plugin instance contract.
pub trait BotPlugin: Send + Sync {
    /// Static manifest for this instance.
    fn manifest(&self) -> &PluginManifest;
    /// Bot-level static system sections (must be byte-identical for all threads).
    fn system_sections(&self) -> Vec<SystemSection> {
        Vec::new()
    }
    /// Static system sections with the current read-only history available for
    /// observation metrics; output must stay byte-identical across threads.
    #[doc(hidden)]
    fn system_sections_for_history(&self, history: &LogicalHistory) -> Vec<SystemSection> {
        let _ = history;
        self.system_sections()
    }
    /// Bot-level static tool source (must be byte-identical for all threads).
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        None
    }
    /// Receive a thread lifecycle event and register/unregister per-thread hook stages.
    fn on_thread_lifecycle(
        &self,
        ctx: &ThreadLifecycleCtx,
        reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError>;
    /// Execute one registered thread hook stage (read-only).
    fn on_thread_hook(&self, ctx: &ThreadHookCtx<'_>) -> HookOutcome;
    /// Post-restore startup reconciliation for this Bot instance.
    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError>;
    /// React to Bot deletion before shutdown.
    fn on_bot_deleted(&self, ctx: &BotDeleteCtx);
    /// Shut down this instance.
    fn shutdown(&self, ctx: &ShutdownCtx) -> Result<(), PluginError>;

    /// Busy snapshot (default empty).
    fn busy_snapshot(&self) -> BusySnapshot {
        BusySnapshot::default()
    }
    /// Wait up to timeout for plugin idle.
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let _ = timeout;
        IdleStatus::Idle
    }
    /// Work counters.
    fn work_counts(&self) -> WorkCounts {
        WorkCounts::default()
    }
    /// Convert blocking foreground work of one thread to background.
    fn background_thread(&self, thread_id: &agos_domain::ThreadId) -> Vec<ToolCallId> {
        let _ = thread_id;
        Vec::new()
    }
    /// Cancel plugin-owned work of one thread.
    fn cancel_thread_work(
        &self,
        thread_id: &agos_domain::ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let _ = (thread_id, reason, wake);
        Vec::new()
    }
    /// Converge closed threads.
    fn converge_closed_threads(&self, closed: &[agos_domain::ThreadId]) -> Result<(), PluginError> {
        let _ = closed;
        Ok(())
    }
}

/// Convenience extension trait to build an open context for tests/tools.
pub trait PluginFactoryExt {
    /// Build an open context.
    fn make_open_ctx(
        &self,
        bot_id: BotId,
        config: JsonValue,
        host: Arc<dyn PluginHost>,
        mode: crate::PluginOpenMode,
        had_prior_registration: bool,
        now: Timestamp,
    ) -> PluginOpenCtx;
}

impl<T: PluginFactory + ?Sized> PluginFactoryExt for T {
    fn make_open_ctx(
        &self,
        bot_id: BotId,
        config: JsonValue,
        host: Arc<dyn PluginHost>,
        mode: crate::PluginOpenMode,
        had_prior_registration: bool,
        now: Timestamp,
    ) -> PluginOpenCtx {
        PluginOpenCtx {
            bot_id,
            config,
            host,
            mode,
            had_prior_registration,
            now,
        }
    }
}
