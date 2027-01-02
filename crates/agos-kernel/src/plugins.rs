//! Kernel plugin manager: registry, Bot plugin sets/generations, PluginHost,
//! and the ThreadPluginRuntime bridge.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/kernel.md

use crate::core::Core;
use crate::error::KernelError;
use agos_domain::{
    BotEventBatch, BotId, BotPluginRegisteredPayload, BotPluginRegistration,
    BotPluginUnregisteredPayload, CoreHookExecution, CoreHookOwner, EventEnvelope, EventPayload,
    ForkRestore, GateId, HistoryQuery, HistorySnapshot, IdGenerator, JsonValue, LogicalHistory,
    MessageId, PluginId, ThreadId, Timestamp, ToolCallId, TurnSettled,
};
use agos_model::{ModelDriver, SystemSection};
pub(crate) use agos_plugin::ShutdownReason;
use agos_plugin::{
    BotDeleteCtx, BotPlugin, BotStartupCtx, EnqueueOptions, HookLedgerQuery, OwnBlockQuery,
    PluginBlockDraft, PluginBlockView, PluginDiagnostic, PluginError, PluginErrorKind,
    PluginFactory, PluginHost, PluginManifest, PluginOpenCtx, PluginOpenError, PluginOpenMode,
    PluginRegistry, ShutdownCtx, ThreadHookCtx, ThreadHookRegistrar, ThreadLifecycleCtx,
};
use agos_thread::plugin_hooks::{ForkPointView, HookOutcome, PluginHookResult, ThreadVisibility};
use agos_thread::{
    BusySnapshot, ForkPoint, GateOutcome, HostError, IdleStatus, OpaqueRow, Ownership, SpawnError,
    TaskSpec, ThreadHookCall, ThreadHookMask, ThreadHookStage, ThreadInfoView,
    ThreadLifecycleEvent, ThreadPluginRuntime, TimerKey, ToolSource, WakeInput, WorkCounts,
};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

struct DegradedPlugin {
    manifest: PluginManifest,
}

impl BotPlugin for DegradedPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }
    fn on_thread_lifecycle(
        &self,
        _ctx: &ThreadLifecycleCtx,
        _reg: &mut dyn ThreadHookRegistrar,
    ) -> Result<(), PluginError> {
        Ok(())
    }
    fn on_thread_hook(&self, _ctx: &ThreadHookCtx<'_>) -> HookOutcome {
        HookOutcome::Empty
    }
    fn startup(&self, _ctx: &BotStartupCtx) -> Result<(), PluginError> {
        Ok(())
    }
    fn on_bot_deleted(&self, _ctx: &BotDeleteCtx) {}
    fn shutdown(&self, _ctx: &ShutdownCtx) -> Result<(), PluginError> {
        Ok(())
    }
}
/// One open plugin instance owned by a Bot.
pub(crate) struct BotPluginInstance {
    pub(crate) registration: BotPluginRegistration,
    pub(crate) plugin: Arc<dyn BotPlugin>,
    pub(crate) host: Arc<PluginHostImpl>,
}
/// Current ordered plugin set + generation for one Bot.
#[derive(Clone, Default)]
pub(crate) struct BotPluginSet {
    pub(crate) generation: u64,
    pub(crate) plugins: Vec<Arc<BotPluginInstance>>,
}
impl BotPluginSet {
    pub(crate) fn find(&self, plugin_id: &PluginId) -> Option<Arc<BotPluginInstance>> {
        self.plugins
            .iter()
            .find(|instance| &instance.registration.plugin_id == plugin_id)
            .cloned()
    }
}
/// Kernel plugin manager state shared by Core.
pub(crate) struct PluginState {
    pub(crate) registry: PluginRegistry,
    pub(crate) bots: BTreeMap<BotId, BotPluginSet>,
    pub(crate) thread_masks: BTreeMap<(BotId, ThreadId), BTreeMap<String, ThreadHookMask>>,
    pub(crate) owned_timers: BTreeMap<(BotId, String), BTreeSet<TimerKey>>,
    pub(crate) ever_registered: BTreeSet<(BotId, String)>,
    pub(crate) diagnostics: Vec<PluginDiagnostic>,
    pub(crate) next_generation: u64,
    pub(crate) installed: bool,
}
impl Default for PluginState {
    fn default() -> Self {
        Self {
            registry: PluginRegistry::default(),
            bots: BTreeMap::new(),
            thread_masks: BTreeMap::new(),
            owned_timers: BTreeMap::new(),
            ever_registered: BTreeSet::new(),
            diagnostics: Vec::new(),
            next_generation: 1,
            installed: false,
        }
    }
}
impl PluginState {
    fn record_diagnostic(&mut self, diagnostic: PluginDiagnostic) {
        if self.diagnostics.len() >= 256 {
            self.diagnostics.remove(0);
        }
        self.diagnostics.push(diagnostic);
    }
}
/// Concrete controlled host handed to one `(Bot, plugin)` instance.
pub(crate) struct PluginHostImpl {
    core: Weak<Core>,
    bot_id: BotId,
    plugin_id: PluginId,
    config: JsonValue,
    data_dir: PathBuf,
    ids: Arc<dyn IdGenerator>,
}
impl PluginHostImpl {
    fn core(&self) -> Result<Arc<Core>, HostError> {
        self.core
            .upgrade()
            .ok_or_else(|| HostError::Internal("kernel core is shutting down".to_owned()))
    }
    fn check_thread_owned(
        &self,
        core: &Core,
        thread: &ThreadId,
    ) -> Result<ThreadInfoView, HostError> {
        let Some(meta) = core.thread_meta(thread) else {
            return Err(HostError::NotFound);
        };
        if meta.bot_id != self.bot_id {
            return Err(HostError::Conflict("cross-bot thread access".to_owned()));
        }
        if let Some(live) = core.registry_get(thread) {
            return Ok(live.info_view());
        }
        let record = core
            .with_storage(|storage| storage.get_thread(thread))
            .map_err(|error| HostError::Internal(error.to_string()))?;
        let Some(record) = record else {
            return Err(HostError::NotFound);
        };
        let visibility = if record.origin == agos_domain::ThreadOrigin::User
            && record.parent_thread_id.is_none()
        {
            ThreadVisibility::Public
        } else {
            ThreadVisibility::Internal
        };
        Ok(ThreadInfoView {
            bot_id: record.bot_id,
            thread_id: record.thread_id,
            title: record.title,
            parent: record.parent_thread_id.clone(),
            priority: record.priority,
            origin: record.origin,
            durability: agos_thread::Durability::Durable,
            ownership: if record.parent_thread_id.is_some() {
                Ownership::SourceSubthread
            } else {
                Ownership::BotRootDetached
            },
            task_tag: None,
            visibility,
            fork_source: None,
            fork_restore: None,
            created_by_plugin: record.created_by_plugin,
            active: record.status == agos_storage::ThreadStatus::Active,
            current_root_trigger: None,
            is_internal: visibility.is_internal(),
            is_user_thread: record.origin == agos_domain::ThreadOrigin::User
                && !visibility.is_internal(),
        })
    }
    fn has_registered_hooks(&self, core: &Core, thread: &ThreadId) -> bool {
        let state = core
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .thread_masks
            .get(&(self.bot_id.clone(), thread.clone()))
            .and_then(|masks| masks.get(self.plugin_id.as_str()))
            .is_some_and(|mask| !mask.is_empty())
    }
}
impl PluginHost for PluginHostImpl {
    fn bot_id(&self) -> &BotId {
        &self.bot_id
    }
    fn config(&self) -> &JsonValue {
        &self.config
    }
    fn data_dir(&self) -> Result<PathBuf, PluginError> {
        let core = self
            .core()
            .map_err(|error| PluginError::new(PluginErrorKind::OpenFailed, error.to_string()))?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::BotData) {
            return Err(PluginError::new(
                PluginErrorKind::Forbidden,
                "plugin lacks BotData capability",
            ));
        }
        if core.bot_deleted(&self.bot_id) {
            return Err(PluginError::new(
                PluginErrorKind::Forbidden,
                "deleted Bot refuses plugin data access",
            ));
        }
        agos_plugin::ensure_data_dir(&self.data_dir)?;
        Ok(self.data_dir.clone())
    }
    fn now(&self) -> Timestamp {
        self.core
            .upgrade()
            .map(|core| Core::now(&core))
            .unwrap_or_else(|| Timestamp::from_unix_millis(0))
    }
    fn ids(&self) -> &dyn IdGenerator {
        self.ids.as_ref()
    }
    fn thread_info(&self, thread: &ThreadId) -> Result<ThreadInfoView, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)
    }
    fn list_threads(&self) -> Result<Vec<ThreadInfoView>, HostError> {
        let core = self.core()?;
        let mut views = Vec::new();
        {
            let threads = core
                .threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for thread in threads.values() {
                if thread.bot_id() == &self.bot_id {
                    views.push(thread.info_view());
                }
            }
        }
        views.sort_by(|left, right| left.thread_id.as_str().cmp(right.thread_id.as_str()));
        Ok(views)
    }
    fn history(
        &self,
        thread: &ThreadId,
        query: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        <Core as agos_thread::HookHost>::thread_history(&core, &self.bot_id, thread, query)
    }
    fn full_history(&self, thread: &ThreadId) -> Result<LogicalHistory, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        <Core as agos_thread::HookHost>::full_history(&core, &self.bot_id, thread)
    }
    fn own_blocks(
        &self,
        thread: &ThreadId,
        _query: &OwnBlockQuery,
    ) -> Result<Vec<PluginBlockView>, HostError> {
        let core = self.core()?;
        if core.bot_deleted(&self.bot_id) {
            return Err(HostError::Conflict("bot is deleted".to_owned()));
        }
        self.check_thread_owned(&core, thread)?;
        // Plugin block envelope lands in P1b; generic host API is stable and empty in P1a.
        Ok(Vec::new())
    }
    fn hook_ledger(
        &self,
        thread: &ThreadId,
        query: &HookLedgerQuery,
    ) -> Result<Vec<CoreHookExecution>, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        let mut records = if let Some(live) = core.registry_get(thread) {
            live.core_ledger()
        } else {
            core.with_storage(|storage| storage.thread_hook_ledger(thread))
                .map_err(|error| HostError::Internal(error.to_string()))?
        };
        records.retain(|record| {
            let own = matches!(
                &record.owner,
                CoreHookOwner::Plugin { plugin_id } if plugin_id == self.plugin_id.as_str()
            );
            let scope_ok = query
                .scope
                .as_ref()
                .is_none_or(|scope| &record.scope == scope);
            let stage_ok = query.stage.is_none_or(|stage| record.stage == stage);
            own && scope_ok && stage_ok
        });
        Ok(records)
    }
    fn settled_turns(&self) -> Result<Vec<TurnSettled>, HostError> {
        let core = self.core()?;
        <Core as agos_thread::HookHost>::settled_turns(&core, &self.bot_id)
    }
    fn ledger_rows(&self, thread: &ThreadId) -> Result<Vec<OpaqueRow>, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        let handle = core
            .with_storage(|storage| Ok(storage.handle()))
            .map_err(|error| HostError::Internal(error.to_string()))?;
        let rows = handle
            .tool_ledger_rows(&self.bot_id, thread)
            .map_err(|error| HostError::Internal(error.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|row| OpaqueRow {
                extension: "agos-tools".to_owned(),
                key: row.key,
                payload: row.payload,
            })
            .collect())
    }
    fn register_thread_hooks(
        &self,
        thread: &ThreadId,
        mask: ThreadHookMask,
    ) -> Result<(), HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::ThreadHooks) {
            return Err(HostError::Conflict(
                "plugin lacks ThreadHooks capability".to_owned(),
            ));
        }
        self.check_thread_owned(&core, thread)?;
        let mut state = core
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = state
            .thread_masks
            .entry((self.bot_id.clone(), thread.clone()))
            .or_default();
        let current = entry
            .get(self.plugin_id.as_str())
            .copied()
            .unwrap_or_default();
        entry.insert(self.plugin_id.as_str().to_owned(), current.union(mask));
        Ok(())
    }
    fn unregister_thread_hooks(
        &self,
        thread: &ThreadId,
        mask: ThreadHookMask,
    ) -> Result<(), HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::ThreadHooks) {
            return Err(HostError::Conflict(
                "plugin lacks ThreadHooks capability".to_owned(),
            ));
        }
        self.check_thread_owned(&core, thread)?;
        let mut state = core
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = state
            .thread_masks
            .get_mut(&(self.bot_id.clone(), thread.clone()))
        {
            if let Some(current) = entry.get_mut(self.plugin_id.as_str()) {
                let updated = current.difference(mask);
                if updated.is_empty() {
                    entry.remove(self.plugin_id.as_str());
                } else {
                    *current = updated;
                }
            }
            if entry.is_empty() {
                state
                    .thread_masks
                    .remove(&(self.bot_id.clone(), thread.clone()));
            }
        }
        Ok(())
    }
    fn enqueue_plugin_block(
        &self,
        thread: &ThreadId,
        draft: PluginBlockDraft,
        _opts: EnqueueOptions,
    ) -> Result<MessageId, HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::SpecialBlocks) {
            return Err(HostError::Conflict(
                "plugin lacks SpecialBlocks capability".to_owned(),
            ));
        }
        if core.bot_deleted(&self.bot_id) {
            return Err(HostError::Conflict("bot is deleted".to_owned()));
        }
        let Some(meta) = core.thread_meta(thread) else {
            return Err(HostError::NotFound);
        };
        if meta.bot_id != self.bot_id {
            return Err(HostError::Conflict("cross-bot thread access".to_owned()));
        }
        let Some(live) = core.registry_get(thread) else {
            return Err(HostError::NotFound);
        };
        let info = live.info_view();
        let owned = info.created_by_plugin.as_ref() == Some(&self.plugin_id);
        if !owned
            && (!core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::ThreadHooks)
                || !self.has_registered_hooks(&core, thread))
        {
            return Err(HostError::Conflict(
                "enqueue_plugin_block requires an owned task thread or registered hooks".to_owned(),
            ));
        }
        if draft.plugin_kind.trim().is_empty() || draft.body.trim().is_empty() {
            return Err(HostError::Invalid(
                "plugin block draft requires non-empty plugin_kind and body".to_owned(),
            ));
        }
        Err(HostError::Invalid(
            "Plugin special block envelope is reserved for P1b".to_owned(),
        ))
    }
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::InternalTasks) {
            return Err(HostError::Conflict(
                "plugin lacks InternalTasks capability".to_owned(),
            ));
        }
        if spec.bot_id != self.bot_id {
            return Err(HostError::Conflict("cross-bot task spawn".to_owned()));
        }
        let thread_id = core
            .spawn_task_thread_owned(spec, Some(self.plugin_id.clone()))
            .map_err(map_kernel_to_host)?;
        Ok(thread_id)
    }
    fn capture_fork_point(&self, thread: &ThreadId) -> Result<ForkPoint, HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::InternalTasks) {
            return Err(HostError::Conflict(
                "plugin lacks InternalTasks capability".to_owned(),
            ));
        }
        self.check_thread_owned(&core, thread)?;
        let live = core.registry_get(thread).ok_or(HostError::NotFound)?;
        Ok(live.capture_fork_point())
    }
    fn spawn_task_thread_at(
        &self,
        point: ForkPoint,
        spec: TaskSpec,
    ) -> Result<ThreadId, HostError> {
        if spec.bot_id != self.bot_id || point.bot != self.bot_id {
            return Err(HostError::Conflict("cross-bot task spawn".to_owned()));
        }
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::InternalTasks) {
            return Err(HostError::Conflict(
                "plugin lacks InternalTasks capability".to_owned(),
            ));
        }
        core.spawn_task_thread_at_owned(point, spec, Some(self.plugin_id.clone()))
            .map_err(map_kernel_to_host)
    }
    fn wake_thread(&self, thread: &ThreadId, input: WakeInput) -> Result<(), HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        if input
            .item
            .content
            .iter()
            .any(|block| matches!(block, agos_domain::ContentBlock::Special(_)))
        {
            return Err(HostError::Invalid(
                "wake_thread cannot deliver arbitrary special block content".to_owned(),
            ));
        }
        <Core as agos_thread::HookHost>::wake_thread(&core, thread, input)
    }
    fn interrupt_thread(&self, thread: &ThreadId) -> Result<bool, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        <Core as agos_thread::HookHost>::interrupt_thread(&core, thread)
    }
    fn retire_thread(&self, thread: &ThreadId) -> Result<(), HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        <Core as agos_thread::HookHost>::retire_thread(&core, thread)
    }
    fn complete_turn_gate(
        &self,
        thread: &ThreadId,
        gate: &GateId,
        outcome: GateOutcome,
    ) -> Result<(), HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        <Core as agos_thread::HookHost>::complete_turn_gate(&core, thread, gate, outcome)
    }
    fn schedule_callback(
        &self,
        at: Timestamp,
        callback: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<TimerKey, HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::BackgroundWork) {
            return Err(HostError::Conflict(
                "plugin lacks BackgroundWork capability".to_owned(),
            ));
        }
        let weak_core = Arc::downgrade(&core);
        let bot_id = self.bot_id.clone();
        let plugin_id = self.plugin_id.as_str().to_owned();
        let guarded = Box::new(move || {
            let Some(core) = weak_core.upgrade() else {
                return;
            };
            let current = {
                let state = core
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state
                    .bots
                    .get(&bot_id)
                    .and_then(|set| {
                        set.plugins
                            .iter()
                            .find(|instance| instance.registration.plugin_id.as_str() == plugin_id)
                    })
                    .is_some()
            };
            if current {
                callback();
            }
        });
        let key = <Core as agos_thread::HookHost>::schedule_callback(&core, at, guarded)?;
        let mut state = core
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .owned_timers
            .entry((self.bot_id.clone(), self.plugin_id.as_str().to_owned()))
            .or_default()
            .insert(key);
        Ok(key)
    }
    fn cancel_callback(&self, key: TimerKey) -> bool {
        let Ok(core) = self.core() else {
            return false;
        };
        {
            let mut state = core
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(timers) = state
                .owned_timers
                .get_mut(&(self.bot_id.clone(), self.plugin_id.as_str().to_owned()))
            {
                timers.remove(&key);
            }
        }
        <Core as agos_thread::HookHost>::cancel_callback(&core, key)
    }
    fn spawn_blocking(&self, f: agos_thread::BoxedTask) -> Result<(), SpawnError> {
        let core = self
            .core()
            .map_err(|error| SpawnError::Rejected(error.to_string()))?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::BackgroundWork) {
            return Err(SpawnError::Rejected(
                "plugin lacks BackgroundWork capability".to_owned(),
            ));
        }
        <Core as agos_thread::HookHost>::spawn_blocking(&core, f)
    }
    fn background_driver(&self) -> Arc<dyn ModelDriver> {
        self.core
            .upgrade()
            .map(|core| Core::background_driver(&core))
            .unwrap_or_else(|| {
                panic!("kernel core is shutting down while requesting background driver")
            })
    }
    fn diagnostics(&self, diagnostic: PluginDiagnostic) {
        if let Ok(core) = self.core() {
            let mut state = core
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.record_diagnostic(diagnostic);
        }
    }
    fn busy_snapshot(&self) -> BusySnapshot {
        self.core
            .upgrade()
            .and_then(|core| {
                core.plugin_instance_for_bot(&self.bot_id, &self.plugin_id)
                    .map(|instance| instance.plugin.busy_snapshot())
            })
            .unwrap_or_default()
    }
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        self.core
            .upgrade()
            .and_then(|core| {
                core.plugin_instance_for_bot(&self.bot_id, &self.plugin_id)
                    .map(|instance| instance.plugin.wait_idle(timeout))
            })
            .unwrap_or(IdleStatus::Idle)
    }
    fn work_counts(&self) -> WorkCounts {
        self.core
            .upgrade()
            .and_then(|core| {
                core.plugin_instance_for_bot(&self.bot_id, &self.plugin_id)
                    .map(|instance| instance.plugin.work_counts())
            })
            .unwrap_or_default()
    }
    fn background_thread(&self, thread: &ThreadId) -> Vec<ToolCallId> {
        self.core
            .upgrade()
            .and_then(|core| {
                core.plugin_instance_for_bot(&self.bot_id, &self.plugin_id)
                    .map(|instance| instance.plugin.background_thread(thread))
            })
            .unwrap_or_default()
    }
    fn cancel_thread_work(&self, thread: &ThreadId, reason: &str, wake: bool) -> Vec<ToolCallId> {
        self.core
            .upgrade()
            .and_then(|core| {
                core.plugin_instance_for_bot(&self.bot_id, &self.plugin_id)
                    .map(|instance| instance.plugin.cancel_thread_work(thread, reason, wake))
            })
            .unwrap_or_default()
    }
    fn converge_closed_threads(&self, threads: &[ThreadId]) -> Result<(), HostError> {
        let core = self.core()?;
        let instance = {
            let state = core
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .bots
                .get(&self.bot_id)
                .and_then(|set| set.find(&self.plugin_id))
        };
        if let Some(instance) = instance {
            instance
                .plugin
                .converge_closed_threads(threads)
                .map_err(|error| HostError::Internal(error.to_string()))?;
        }
        Ok(())
    }
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        self.core.upgrade().and_then(|core| {
            core.plugin_instance_for_bot(&self.bot_id, &self.plugin_id)
                .and_then(|instance| instance.plugin.tool_source())
        })
    }
}
fn map_kernel_to_host(error: KernelError) -> HostError {
    match error {
        KernelError::NotFound => HostError::NotFound,
        KernelError::Conflict(message) | KernelError::Invalid(message) => {
            HostError::Conflict(message)
        }
        KernelError::Reentrant => HostError::Reentrant,
        other => HostError::Internal(other.to_string()),
    }
}
struct MaskRegistrar {
    mask: ThreadHookMask,
}
impl ThreadHookRegistrar for MaskRegistrar {
    fn register(&mut self, stages: ThreadHookMask) -> Result<(), PluginError> {
        self.mask = self.mask.union(stages);
        Ok(())
    }
    fn unregister(&mut self, stages: ThreadHookMask) -> Result<(), PluginError> {
        self.mask = self.mask.difference(stages);
        Ok(())
    }
}
impl Core {
    pub(crate) fn install_plugin_registry(
        self: &Arc<Self>,
        registry: PluginRegistry,
    ) -> Result<(), KernelError> {
        registry.validate().map_err(KernelError::Plugin)?;
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.registry = registry;
        state.installed = true;
        Ok(())
    }
    pub(crate) fn set_default_plugins(&self, plugins: Vec<BotPluginRegistration>) {
        *self
            .default_plugins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = plugins;
    }
    pub(crate) fn default_plugins(&self) -> Vec<BotPluginRegistration> {
        self.default_plugins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    pub(crate) fn plugin_data_root(&self) -> PathBuf {
        if let Some(root) = self.plugin_data_root.get() {
            return root.clone();
        }
        let derived = self
            .storage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(|storage| storage.database_path().map(|path| path.to_path_buf()))
            .and_then(|path| {
                path.parent()
                    .and_then(|data| data.parent())
                    .map(|home| home.to_path_buf())
            })
            .unwrap_or_else(|| {
                std::env::temp_dir().join("agos-plugin-data").join(format!(
                    "{}-{}",
                    std::process::id(),
                    self as *const Core as usize
                ))
            });
        let _ = self.plugin_data_root.set(derived.clone());
        derived
    }
    pub(crate) fn set_plugin_data_root(&self, root: PathBuf) {
        let _ = self.plugin_data_root.set(root);
    }
    fn plugin_data_dir(&self, bot_id: &BotId, plugin_id: &PluginId) -> PathBuf {
        self.plugin_data_root()
            .join("bots")
            .join(bot_id.as_str())
            .join("plugins")
            .join(plugin_id.as_str())
    }
    pub(crate) fn manifest_for_plugin(&self, plugin_id: &PluginId) -> Option<PluginManifest> {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .registry
            .factory(plugin_id)
            .map(|factory| factory.manifest())
    }
    fn plugin_has_capability(
        &self,
        plugin_id: &PluginId,
        capability: agos_plugin::Capability,
    ) -> bool {
        self.manifest_for_plugin(plugin_id)
            .is_some_and(|manifest| manifest.capabilities.contains(&capability))
    }
    fn plugin_instance_for_bot(
        &self,
        bot_id: &BotId,
        plugin_id: &PluginId,
    ) -> Option<Arc<BotPluginInstance>> {
        self.plugin_set_for_bot(bot_id).find(plugin_id)
    }
    fn bot_plugin_factory(
        &self,
        plugin_id: &PluginId,
    ) -> Result<Arc<dyn PluginFactory>, KernelError> {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.registry.factory(plugin_id).ok_or_else(|| {
            KernelError::Plugin(PluginError::invalid_config(format!(
                "plugin factory {plugin_id} is not compiled/registered"
            )))
        })
    }
    fn make_plugin_host(
        self: &Arc<Self>,
        bot_id: &BotId,
        registration: &BotPluginRegistration,
    ) -> Arc<PluginHostImpl> {
        Arc::new(PluginHostImpl {
            core: Arc::downgrade(self),
            bot_id: bot_id.clone(),
            plugin_id: registration.plugin_id.clone(),
            config: registration.config.clone(),
            data_dir: self.plugin_data_dir(bot_id, &registration.plugin_id),
            ids: Arc::clone(&self.ids),
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn open_plugin_instance(
        self: &Arc<Self>,
        bot_id: &BotId,
        registration: BotPluginRegistration,
        mode: PluginOpenMode,
        had_prior_registration: bool,
        existing_set: &BotPluginSet,
        now: Timestamp,
    ) -> Result<Arc<BotPluginInstance>, KernelError> {
        registration
            .validate()
            .map_err(|error| KernelError::Plugin(PluginError::invalid_config(error)))?;
        let factory = self.bot_plugin_factory(&registration.plugin_id)?;
        let manifest = factory.manifest();
        manifest.validate().map_err(KernelError::Plugin)?;
        if manifest.version != registration.version {
            return Err(KernelError::Plugin(PluginError::invalid_config(format!(
                "plugin {} version {} does not match compiled version {}",
                registration.plugin_id, registration.version, manifest.version
            ))));
        }
        factory
            .validate_config(&registration.config)
            .map_err(KernelError::Plugin)?;
        let host = self.make_plugin_host(bot_id, &registration);
        let ctx = PluginOpenCtx {
            bot_id: bot_id.clone(),
            config: registration.config.clone(),
            host: Arc::clone(&host) as Arc<dyn PluginHost>,
            mode,
            had_prior_registration,
            now,
        };
        let opened = catch_unwind(AssertUnwindSafe(|| factory.open(ctx))).map_err(|_| {
            KernelError::Plugin(PluginError::new(
                PluginErrorKind::OpenFailed,
                "plugin open panicked",
            ))
        })?;
        let plugin = match opened {
            Ok(plugin) => plugin,
            Err(PluginOpenError::Fatal(error)) => return Err(KernelError::Plugin(error)),
            Err(PluginOpenError::Degraded(error)) => {
                let mut state = self
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.record_diagnostic(PluginDiagnostic::new(
                    registration.plugin_id.clone(),
                    format!("plugin opened degraded: {error}"),
                ));
                let plugin: Arc<dyn BotPlugin> = Arc::new(DegradedPlugin { manifest });
                return Ok(Arc::new(BotPluginInstance {
                    registration,
                    plugin,
                    host,
                }));
            }
        };
        // Static contributions and capability validation.
        let sections =
            catch_unwind(AssertUnwindSafe(|| plugin.system_sections())).map_err(|_| {
                KernelError::Plugin(PluginError::new(
                    PluginErrorKind::OpenFailed,
                    "system_sections panicked",
                ))
            })?;
        if !sections.is_empty()
            && !manifest
                .capabilities
                .contains(&agos_plugin::Capability::SystemPrompt)
        {
            return Err(KernelError::Plugin(PluginError::invalid_config(
                "plugin contributed system_sections without SystemPrompt capability",
            )));
        }
        let mut existing_markers = BTreeSet::new();
        for existing in &existing_set.plugins {
            for section in existing.plugin.system_sections() {
                existing_markers.insert(section.marker.as_str().to_owned());
            }
        }
        let mut own_markers = BTreeSet::new();
        for section in &sections {
            let marker = section.marker.as_str().to_owned();
            if !own_markers.insert(marker.clone()) || existing_markers.contains(&marker) {
                return Err(KernelError::Plugin(PluginError::invalid_config(format!(
                    "duplicate static system section marker {marker}"
                ))));
            }
            if section.content.trim().is_empty() {
                return Err(KernelError::Plugin(PluginError::invalid_config(
                    "static system section content must not be empty",
                )));
            }
        }
        if plugin.tool_source().is_some()
            && !manifest
                .capabilities
                .contains(&agos_plugin::Capability::ToolProvider)
        {
            return Err(KernelError::Plugin(PluginError::invalid_config(
                "plugin contributed tool_source without ToolProvider capability",
            )));
        }
        Ok(Arc::new(BotPluginInstance {
            registration,
            plugin,
            host,
        }))
    }
    pub(crate) fn open_bot_plugins_create(
        self: &Arc<Self>,
        bot_id: &BotId,
        registrations: &[BotPluginRegistration],
        now: Timestamp,
    ) -> Result<BotPluginSet, KernelError> {
        let mut normalized = Vec::with_capacity(registrations.len());
        let mut seen = BTreeSet::new();
        for registration in registrations.iter() {
            if !seen.insert(registration.plugin_id.clone()) {
                return Err(KernelError::Plugin(PluginError::invalid_config(format!(
                    "duplicate plugin id {} in Bot create plugins",
                    registration.plugin_id
                ))));
            }
            normalized.push(registration.clone());
        }
        let mut set = BotPluginSet::default();
        let mut first_error = None;
        for registration in normalized {
            match self.open_plugin_instance(
                bot_id,
                registration,
                PluginOpenMode::Create,
                false,
                &set,
                now,
            ) {
                Ok(instance) => {
                    set.plugins.push(instance);
                }
                Err(error) => {
                    first_error = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = first_error {
            for instance in set.plugins.iter().rev() {
                let ctx = ShutdownCtx {
                    bot_id: bot_id.clone(),
                    host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
                    reason: ShutdownReason::BotDeleted,
                };
                let _ = catch_unwind(AssertUnwindSafe(|| instance.plugin.shutdown(&ctx)));
            }
            return Err(error);
        }
        set.generation = self.alloc_generation();
        Ok(set)
    }
    fn alloc_generation(&self) -> u64 {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let generation = state.next_generation;
        state.next_generation = state.next_generation.saturating_add(1);
        generation
    }
    pub(crate) fn install_bot_plugin_set(&self, bot_id: BotId, set: BotPluginSet) {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for instance in &set.plugins {
            state.ever_registered.insert((
                bot_id.clone(),
                instance.registration.plugin_id.as_str().to_owned(),
            ));
        }
        state.bots.insert(bot_id, set);
    }
    pub(crate) fn startup_bot_plugins(
        self: &Arc<Self>,
        bot_id: &BotId,
        set: &BotPluginSet,
        now: Timestamp,
    ) -> Result<(), KernelError> {
        for instance in &set.plugins {
            let ctx = BotStartupCtx {
                bot_id: bot_id.clone(),
                host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
                now,
            };
            let result =
                catch_unwind(AssertUnwindSafe(|| instance.plugin.startup(&ctx))).map_err(|_| {
                    KernelError::Plugin(PluginError::new(
                        PluginErrorKind::LifecycleFailed,
                        "plugin startup panicked",
                    ))
                })?;
            result.map_err(KernelError::Plugin)?;
        }
        Ok(())
    }
    pub(crate) fn restore_bot_plugins(
        self: &Arc<Self>,
        loaded_bots: &BTreeMap<BotId, agos_bot::BotRecord>,
    ) -> Result<(), KernelError> {
        let now = Core::now(self);
        for (bot_id, record) in loaded_bots {
            if record.is_deleted() {
                let mut state = self
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.bots.insert(bot_id.clone(), BotPluginSet::default());
                continue;
            }
            let registrations = if record.plugins.is_empty() {
                self.with_storage(|storage| storage.list_bot_plugins(bot_id))?
            } else {
                record.plugins.clone()
            };
            let mut set = BotPluginSet::default();
            let mut first_error = None;
            for registration in registrations {
                match self.open_plugin_instance(
                    bot_id,
                    registration,
                    PluginOpenMode::Restore,
                    true,
                    &set,
                    now,
                ) {
                    Ok(instance) => set.plugins.push(instance),
                    Err(error) => {
                        first_error = Some(error);
                        break;
                    }
                }
            }
            if let Some(error) = first_error {
                for instance in set.plugins.iter().rev() {
                    let ctx = ShutdownCtx {
                        bot_id: bot_id.clone(),
                        host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
                        reason: ShutdownReason::ServiceShutdown,
                    };
                    let _ = catch_unwind(AssertUnwindSafe(|| instance.plugin.shutdown(&ctx)));
                }
                return Err(error);
            }
            set.generation = self.alloc_generation();
            self.install_bot_plugin_set(bot_id.clone(), set);
        }
        Ok(())
    }
    pub(crate) fn startup_all_bot_plugins(self: &Arc<Self>) -> Result<(), KernelError> {
        let sets: Vec<(BotId, BotPluginSet)> = {
            let state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .bots
                .iter()
                .filter(|(bot_id, _)| !self.bot_deleted(bot_id))
                .map(|(bot_id, set)| (bot_id.clone(), set.clone()))
                .collect()
        };
        let now = Core::now(self);
        for (bot_id, set) in sets {
            self.startup_bot_plugins(&bot_id, &set, now)?;
        }
        Ok(())
    }
    pub(crate) fn shutdown_all_bot_plugins(self: &Arc<Self>, reason: ShutdownReason) {
        let bot_ids: Vec<BotId> = {
            let state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.bots.keys().cloned().collect()
        };
        for bot_id in bot_ids.into_iter().rev() {
            let _ = self.shutdown_bot_plugins_reverse(&bot_id, reason);
        }
    }
    pub(crate) fn cancel_bot_plugin_work(&self, bot_id: &BotId) {
        let set = self.plugin_set_for_bot(bot_id);
        let owned_task_ids: Vec<ThreadId> = {
            let registry = self
                .threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            registry
                .values()
                .filter(|thread| thread.bot_id() == bot_id)
                .map(|thread| thread.id().clone())
                .collect()
        };
        for instance in &set.plugins {
            for thread_id in &owned_task_ids {
                let _ = instance
                    .plugin
                    .cancel_thread_work(thread_id, "bot deleted", false);
            }
        }
        let timers: Vec<TimerKey> = {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let keys: Vec<(BotId, String)> = state
                .owned_timers
                .keys()
                .filter(|(timer_bot, _)| timer_bot == bot_id)
                .cloned()
                .collect();
            let mut all = Vec::new();
            for key in keys {
                if let Some(tokens) = state.owned_timers.remove(&key) {
                    all.extend(tokens);
                }
            }
            all
        };
        for key in timers {
            let _ = <Core as agos_thread::HookHost>::cancel_callback(self, key);
        }
    }
    pub(crate) fn plugin_set_for_bot(&self, bot_id: &BotId) -> BotPluginSet {
        self.plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bots
            .get(bot_id)
            .cloned()
            .unwrap_or_default()
    }
    pub(crate) fn all_plugin_instances(&self) -> Vec<Arc<BotPluginInstance>> {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .bots
            .values()
            .flat_map(|set| set.plugins.iter().cloned())
            .collect()
    }
    pub(crate) fn plugin_diagnostics(&self) -> Vec<PluginDiagnostic> {
        self.plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .diagnostics
            .clone()
    }
    fn plugin_registrar_for_thread(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        plugin_id: &PluginId,
    ) -> ThreadHookMask {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .thread_masks
            .get(&(bot_id.clone(), thread_id.clone()))
            .and_then(|masks| masks.get(plugin_id.as_str()))
            .copied()
            .unwrap_or_default()
    }
    fn set_thread_mask(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        plugin_id: &PluginId,
        mask: ThreadHookMask,
    ) {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if mask.is_empty() {
            if let Some(entry) = state
                .thread_masks
                .get_mut(&(bot_id.clone(), thread_id.clone()))
            {
                entry.remove(plugin_id.as_str());
                if entry.is_empty() {
                    state
                        .thread_masks
                        .remove(&(bot_id.clone(), thread_id.clone()));
                }
            }
        } else {
            state
                .thread_masks
                .entry((bot_id.clone(), thread_id.clone()))
                .or_default()
                .insert(plugin_id.as_str().to_owned(), mask);
        }
    }

    fn remove_thread_masks(&self, bot_id: &BotId, thread_id: &ThreadId) {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .thread_masks
            .remove(&(bot_id.clone(), thread_id.clone()));
    }

    pub(crate) fn plugin_thread_closed(&self, bot_id: &BotId, thread_id: &ThreadId) {
        self.remove_thread_masks(bot_id, thread_id);
    }

    fn had_prior_registration(&self, bot_id: &BotId, plugin_id: &PluginId) -> bool {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .ever_registered
            .contains(&(bot_id.clone(), plugin_id.as_str().to_owned()))
    }

    #[allow(clippy::too_many_arguments)]
    fn invoke_instance_lifecycle(
        &self,
        bot_id: &BotId,
        instance: &Arc<BotPluginInstance>,
        event: ThreadLifecycleEvent,
        thread: ThreadInfoView,
        source: Option<ThreadInfoView>,
        fork_point: Option<ForkPointView>,
        fork_restore: Option<ForkRestore>,
        now: Timestamp,
    ) -> Result<ThreadHookMask, PluginError> {
        let manifest = instance.plugin.manifest();
        let current = self.plugin_registrar_for_thread(bot_id, &thread.thread_id, &manifest.id);
        let mut reg = MaskRegistrar { mask: current };
        let ctx = ThreadLifecycleCtx {
            event,
            thread: thread.clone(),
            source,
            fork_point,
            fork_restore,
            host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
            now,
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            instance.plugin.on_thread_lifecycle(&ctx, &mut reg)
        }))
        .map_err(|_| {
            PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "lifecycle callback panicked",
            )
        })?;
        result?;
        if !reg.mask.is_empty()
            && !manifest
                .capabilities
                .contains(&agos_plugin::Capability::ThreadHooks)
        {
            return Err(PluginError::invalid_config(
                "plugin registered thread hooks without ThreadHooks capability",
            ));
        }
        if reg.mask.contains(ThreadHookStage::PreResponseGate)
            && !manifest
                .capabilities
                .contains(&agos_plugin::Capability::PreResponseGate)
        {
            return Err(PluginError::invalid_config(
                "plugin registered PreResponseGate without PreResponseGate capability",
            ));
        }
        Ok(reg.mask)
    }

    fn abort_opened_instance(
        &self,
        bot_id: &BotId,
        instance: &Arc<BotPluginInstance>,
        reason: ShutdownReason,
    ) {
        let ctx = ShutdownCtx {
            bot_id: bot_id.clone(),
            host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
            reason,
        };
        let _ = catch_unwind(AssertUnwindSafe(|| instance.plugin.shutdown(&ctx)));
    }

    pub(crate) fn register_bot_plugin_internal(
        self: &Arc<Self>,
        bot_id: &BotId,
        registration: BotPluginRegistration,
    ) -> Result<(), KernelError> {
        self.ensure_accepting()?;
        let bot = self.bot_record(bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
        }
        registration
            .validate()
            .map_err(|error| KernelError::Plugin(PluginError::invalid_config(error)))?;
        let factory = self.bot_plugin_factory(&registration.plugin_id)?;
        let manifest = factory.manifest();
        manifest.validate().map_err(KernelError::Plugin)?;
        if manifest.version != registration.version {
            return Err(KernelError::Plugin(PluginError::invalid_config(format!(
                "plugin {} version {} does not match compiled version {}",
                registration.plugin_id, registration.version, manifest.version
            ))));
        }
        let existing = self.plugin_set_for_bot(bot_id);
        if existing.find(&registration.plugin_id).is_some() {
            return Err(KernelError::Conflict(format!(
                "plugin {} is already registered for bot {bot_id}",
                registration.plugin_id
            )));
        }
        let had_prior = self.had_prior_registration(bot_id, &registration.plugin_id);
        let now = Core::now(self);
        let instance = self.open_plugin_instance(
            bot_id,
            registration.clone(),
            PluginOpenMode::RegisterExisting,
            had_prior,
            &existing,
            now,
        )?;
        // Pre-commit Attached lifecycle for every existing thread of this Bot.
        let threads: Vec<ThreadInfoView> = {
            let registry = self
                .threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut views: Vec<ThreadInfoView> = registry
                .values()
                .filter(|thread| thread.bot_id() == bot_id)
                .map(|thread| thread.info_view())
                .filter(|info| info.active || info.visibility == ThreadVisibility::Public)
                .collect();
            views.sort_by(|left, right| left.thread_id.as_str().cmp(right.thread_id.as_str()));
            views
        };
        let mut attached_masks: Vec<(ThreadId, ThreadHookMask)> = Vec::new();
        for info in threads {
            let source = info
                .fork_source
                .as_ref()
                .and_then(|source| self.registry_get(source).map(|thread| thread.info_view()));
            match self.invoke_instance_lifecycle(
                bot_id,
                &instance,
                ThreadLifecycleEvent::Attached,
                info.clone(),
                source,
                None,
                info.fork_restore.clone(),
                now,
            ) {
                Ok(mask) => attached_masks.push((info.thread_id, mask)),
                Err(error) => {
                    self.abort_opened_instance(
                        bot_id,
                        &instance,
                        ShutdownReason::PluginUnregistered,
                    );
                    return Err(KernelError::Plugin(error));
                }
            }
        }
        let mut new_set = existing.clone();
        new_set.plugins.push(Arc::clone(&instance));
        new_set.generation = self.alloc_generation();
        let previous_record_plugins = self
            .bot_record(bot_id)
            .map(|record| record.plugins)
            .unwrap_or_default();
        self.apply_registration_commit(bot_id, &instance.registration, &attached_masks, new_set);
        // Post-swap startup so owned tasks see the new generation; rollback
        // state (without emitting an event) if startup fails.
        let startup_ctx = BotStartupCtx {
            bot_id: bot_id.clone(),
            host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
            now,
        };
        let startup_result =
            catch_unwind(AssertUnwindSafe(|| instance.plugin.startup(&startup_ctx)))
                .map_err(|_| {
                    KernelError::Plugin(PluginError::new(
                        PluginErrorKind::LifecycleFailed,
                        "plugin startup panicked",
                    ))
                })
                .and_then(|result| result.map_err(KernelError::Plugin));
        if let Err(error) = startup_result {
            self.rollback_registration_commit(
                bot_id,
                &instance.registration,
                &attached_masks,
                existing,
                previous_record_plugins,
                had_prior,
            );
            self.abort_opened_instance(bot_id, &instance, ShutdownReason::PluginUnregistered);
            return Err(error);
        }
        let event = EventEnvelope::for_bot(
            bot_id.clone(),
            now,
            EventPayload::BotPluginRegistered(BotPluginRegisteredPayload {
                plugin_id: registration.plugin_id.clone(),
                version: registration.version,
                config: registration.config.clone(),
            }),
        );
        let batch = BotEventBatch::new(bot_id.clone(), vec![event])
            .map_err(|error| KernelError::Batch(error.to_string()))?;
        if let Err(error) = self.enqueue.enqueue_bot(batch)
            && !matches!(error, agos_storage::StorageError::Closed)
        {
            return Err(KernelError::Storage(error));
        }
        Ok(())
    }

    fn apply_registration_commit(
        &self,
        bot_id: &BotId,
        registration: &BotPluginRegistration,
        attached_masks: &[(ThreadId, ThreadHookMask)],
        new_set: BotPluginSet,
    ) {
        {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (thread_id, mask) in attached_masks {
                if mask.is_empty() {
                    if let Some(entry) = state
                        .thread_masks
                        .get_mut(&(bot_id.clone(), thread_id.clone()))
                    {
                        entry.remove(registration.plugin_id.as_str());
                    }
                } else {
                    state
                        .thread_masks
                        .entry((bot_id.clone(), thread_id.clone()))
                        .or_default()
                        .insert(registration.plugin_id.as_str().to_owned(), *mask);
                }
            }
            state
                .ever_registered
                .insert((bot_id.clone(), registration.plugin_id.as_str().to_owned()));
            state.bots.insert(bot_id.clone(), new_set);
        }
        {
            let mut bots = self
                .bots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(record) = bots.get_mut(bot_id) {
                record
                    .plugins
                    .retain(|plugin| plugin.plugin_id != registration.plugin_id);
                record.plugins.push(registration.clone());
            }
        }
    }

    fn rollback_registration_commit(
        &self,
        bot_id: &BotId,
        registration: &BotPluginRegistration,
        attached_masks: &[(ThreadId, ThreadHookMask)],
        previous_set: BotPluginSet,
        previous_record_plugins: Vec<BotPluginRegistration>,
        had_prior: bool,
    ) {
        {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (thread_id, _mask) in attached_masks {
                let key = (bot_id.clone(), thread_id.clone());
                if let Some(entry) = state.thread_masks.get_mut(&key) {
                    entry.remove(registration.plugin_id.as_str());
                    if entry.is_empty() {
                        state.thread_masks.remove(&key);
                    }
                }
            }
            if !had_prior {
                state
                    .ever_registered
                    .remove(&(bot_id.clone(), registration.plugin_id.as_str().to_owned()));
            }
            state.bots.insert(bot_id.clone(), previous_set);
        }
        {
            let mut bots = self
                .bots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(record) = bots.get_mut(bot_id) {
                record.plugins = previous_record_plugins;
            }
        }
    }

    pub(crate) fn unregister_bot_plugin_internal(
        self: &Arc<Self>,
        bot_id: &BotId,
        plugin_id: &PluginId,
    ) -> Result<(), KernelError> {
        self.ensure_accepting()?;
        let bot = self.bot_record(bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
        }
        let existing = self.plugin_set_for_bot(bot_id);
        let Some(instance) = existing.find(plugin_id) else {
            return Err(KernelError::NotFound);
        };
        let now = Core::now(self);
        let mut new_set = existing.clone();
        new_set
            .plugins
            .retain(|instance| &instance.registration.plugin_id != plugin_id);
        new_set.generation = self.alloc_generation();
        {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.bots.insert(bot_id.clone(), new_set);
            let keys: Vec<(BotId, ThreadId)> = state
                .thread_masks
                .keys()
                .filter(|(mask_bot, _)| mask_bot == bot_id)
                .cloned()
                .collect();
            for key in keys {
                if let Some(entry) = state.thread_masks.get_mut(&key) {
                    entry.remove(plugin_id.as_str());
                    if entry.is_empty() {
                        state.thread_masks.remove(&key);
                    }
                }
            }
        }
        {
            let mut bots = self
                .bots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(record) = bots.get_mut(bot_id) {
                record
                    .plugins
                    .retain(|plugin| &plugin.plugin_id != plugin_id);
            }
        }
        let event = EventEnvelope::for_bot(
            bot_id.clone(),
            now,
            EventPayload::BotPluginUnregistered(BotPluginUnregisteredPayload {
                plugin_id: plugin_id.clone(),
            }),
        );
        let batch = BotEventBatch::new(bot_id.clone(), vec![event])
            .map_err(|error| KernelError::Batch(error.to_string()))?;
        if let Err(error) = self.enqueue.enqueue_bot(batch)
            && !matches!(error, agos_storage::StorageError::Closed)
        {
            return Err(KernelError::Storage(error));
        }
        // Post-swap cleanup: cancel owned tasks/background/timers and shut down.
        let owned_task_ids: Vec<ThreadId> = {
            let registry = self
                .threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            registry
                .values()
                .filter(|thread| {
                    let info = thread.info_view();
                    &info.bot_id == bot_id && info.created_by_plugin.as_ref() == Some(plugin_id)
                })
                .map(|thread| thread.id().clone())
                .collect()
        };
        for thread_id in &owned_task_ids {
            let _ = instance
                .plugin
                .cancel_thread_work(thread_id, "plugin unregistered", false);
            let _ = <Core as agos_thread::HookHost>::interrupt_thread(self, thread_id);
            let _ = <Core as agos_thread::HookHost>::retire_thread(self, thread_id);
        }
        let timers: Vec<TimerKey> = {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .owned_timers
                .remove(&(bot_id.clone(), plugin_id.as_str().to_owned()))
                .map(|keys| keys.into_iter().collect())
                .unwrap_or_default()
        };
        for key in timers {
            let _ = <Core as agos_thread::HookHost>::cancel_callback(self, key);
        }
        let shutdown_ctx = ShutdownCtx {
            bot_id: bot_id.clone(),
            host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
            reason: ShutdownReason::PluginUnregistered,
        };
        let shutdown_result =
            catch_unwind(AssertUnwindSafe(|| instance.plugin.shutdown(&shutdown_ctx))).map_err(
                |_| {
                    KernelError::Plugin(PluginError::new(
                        PluginErrorKind::LifecycleFailed,
                        "plugin shutdown panicked",
                    ))
                },
            )?;
        shutdown_result.map_err(KernelError::Plugin)?;
        Ok(())
    }

    pub(crate) fn shutdown_bot_plugins(
        &self,
        bot_id: &BotId,
        reason: ShutdownReason,
    ) -> Result<(), KernelError> {
        self.shutdown_bot_plugins_ordered(bot_id, reason, false)
    }

    pub(crate) fn shutdown_bot_plugins_reverse(
        &self,
        bot_id: &BotId,
        reason: ShutdownReason,
    ) -> Result<(), KernelError> {
        self.shutdown_bot_plugins_ordered(bot_id, reason, true)
    }

    fn shutdown_bot_plugins_ordered(
        &self,
        bot_id: &BotId,
        reason: ShutdownReason,
        reverse: bool,
    ) -> Result<(), KernelError> {
        let (set, timers) = {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .thread_masks
                .retain(|(mask_bot, _), _| mask_bot != bot_id);
            let timer_keys: Vec<(BotId, String)> = state
                .owned_timers
                .keys()
                .filter(|(timer_bot, _)| timer_bot == bot_id)
                .cloned()
                .collect();
            let mut timers = Vec::new();
            for key in timer_keys {
                if let Some(tokens) = state.owned_timers.remove(&key) {
                    timers.extend(tokens);
                }
            }
            (state.bots.remove(bot_id).unwrap_or_default(), timers)
        };
        for key in timers {
            let _ = <Core as agos_thread::HookHost>::cancel_callback(self, key);
        }
        let mut first_error = None;
        let instances: Vec<Arc<BotPluginInstance>> = if reverse {
            set.plugins.iter().rev().cloned().collect()
        } else {
            set.plugins.clone()
        };
        for instance in instances {
            let ctx = BotDeleteCtx {
                bot_id: bot_id.clone(),
                host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
            };
            let _ = catch_unwind(AssertUnwindSafe(|| instance.plugin.on_bot_deleted(&ctx)));
            let ctx = ShutdownCtx {
                bot_id: bot_id.clone(),
                host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
                reason,
            };
            let result = catch_unwind(AssertUnwindSafe(|| instance.plugin.shutdown(&ctx)));
            let error = match result {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(KernelError::Plugin(error)),
                Err(_) => Some(KernelError::Plugin(PluginError::new(
                    PluginErrorKind::LifecycleFailed,
                    "plugin shutdown panicked",
                ))),
            };
            if first_error.is_none() {
                first_error = error;
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub(crate) fn plugin_work_counts(&self) -> WorkCounts {
        let sets: Vec<BotPluginSet> = {
            let state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.bots.values().cloned().collect()
        };
        let mut total = WorkCounts::default();
        for set in sets {
            for instance in set.plugins {
                let counts = instance.plugin.work_counts();
                total.running_jobs += counts.running_jobs;
                total.backgrounded_jobs += counts.backgrounded_jobs;
            }
        }
        total
    }

    pub(crate) fn plugin_background_thread(&self, thread_id: &ThreadId) -> Vec<ToolCallId> {
        let Some(meta) = self.thread_meta(thread_id) else {
            return Vec::new();
        };
        let set = self.plugin_set_for_bot(&meta.bot_id);
        let mut calls = Vec::new();
        for instance in set.plugins {
            calls.extend(instance.plugin.background_thread(thread_id));
        }
        calls
    }

    pub(crate) fn plugin_cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let Some(meta) = self.thread_meta(thread_id) else {
            return Vec::new();
        };
        let set = self.plugin_set_for_bot(&meta.bot_id);
        let mut calls = Vec::new();
        for instance in set.plugins {
            calls.extend(instance.plugin.cancel_thread_work(thread_id, reason, wake));
        }
        calls
    }

    pub(crate) fn plugin_converge_closed_threads(&self, closed: &[ThreadId]) {
        let mut bot_ids = BTreeSet::new();
        for thread_id in closed {
            if let Some(meta) = self.thread_meta(thread_id) {
                bot_ids.insert(meta.bot_id);
            }
        }
        for bot_id in bot_ids {
            let set = self.plugin_set_for_bot(&bot_id);
            for instance in set.plugins {
                let _ = instance.plugin.converge_closed_threads(closed);
            }
        }
    }
}

impl ThreadPluginRuntime for Core {
    fn system_sections(&self, bot_id: &BotId) -> Vec<SystemSection> {
        if self.bot_deleted(bot_id) {
            return Vec::new();
        }
        let set = self.plugin_set_for_bot(bot_id);
        let mut sections = Vec::new();
        for instance in set.plugins {
            sections.extend(instance.plugin.system_sections());
        }
        sections
    }

    fn system_sections_for_thread(
        &self,
        bot_id: &BotId,
        history: &LogicalHistory,
    ) -> Vec<SystemSection> {
        if self.bot_deleted(bot_id) {
            return Vec::new();
        }
        let set = self.plugin_set_for_bot(bot_id);
        let mut sections = Vec::new();
        for instance in set.plugins {
            sections.extend(instance.plugin.system_sections_for_history(history));
        }
        sections
    }

    fn tool_sources(&self, bot_id: &BotId) -> Vec<Arc<dyn ToolSource>> {
        if self.bot_deleted(bot_id) {
            return Vec::new();
        }
        let set = self.plugin_set_for_bot(bot_id);
        let mut sources = Vec::new();
        for instance in set.plugins {
            if let Some(source) = instance.plugin.tool_source() {
                sources.push(source);
            }
        }
        sources
    }

    fn on_thread_lifecycle(
        &self,
        event: ThreadLifecycleEvent,
        thread: ThreadInfoView,
        source: Option<ThreadInfoView>,
        fork_point: Option<ForkPointView>,
        fork_restore: Option<ForkRestore>,
    ) -> Result<(), PluginError> {
        let core = self.arc();
        let set = core.plugin_set_for_bot(&thread.bot_id);
        if set.plugins.is_empty() {
            return Ok(());
        }
        let now = Core::now(&core);
        let mut staged: Vec<(PluginId, ThreadHookMask)> = Vec::new();
        for instance in &set.plugins {
            let mask = core
                .invoke_instance_lifecycle(
                    &thread.bot_id,
                    instance,
                    event,
                    thread.clone(),
                    source.clone(),
                    fork_point.clone(),
                    fork_restore.clone(),
                    now,
                )
                .inspect_err(|error| {
                    let mut state = core
                        .plugin_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state.record_diagnostic(PluginDiagnostic::new(
                        instance.registration.plugin_id.clone(),
                        format!("thread lifecycle {event} failed: {error}"),
                    ));
                })?;
            staged.push((instance.registration.plugin_id.clone(), mask));
        }
        for (plugin_id, mask) in staged {
            core.set_thread_mask(&thread.bot_id, &thread.thread_id, &plugin_id, mask);
        }
        Ok(())
    }

    fn invoke_hook(
        &self,
        stage: ThreadHookStage,
        call: &ThreadHookCall<'_>,
    ) -> Vec<PluginHookResult> {
        let core = self.arc();
        let set = core.plugin_set_for_bot(&call.thread.bot_id);
        let masks: BTreeMap<String, ThreadHookMask> = {
            let state = core
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .thread_masks
                .get(&(call.thread.bot_id.clone(), call.thread.thread_id.clone()))
                .cloned()
                .unwrap_or_default()
        };
        let mut results = Vec::new();
        for instance in set.plugins {
            let plugin_id = instance.registration.plugin_id.clone();
            let mask = masks.get(plugin_id.as_str()).copied().unwrap_or_default();
            if !mask.contains(stage) {
                continue;
            }
            if call.executed_plugins.contains(plugin_id.as_str()) {
                continue;
            }
            let ctx = ThreadHookCtx {
                stage,
                thread: call.thread,
                root: call.root,
                trigger_message_id: call.trigger_message_id,
                history: call.history,
                delivered_message_ids: call.delivered_message_ids,
                task_context: call.task_context,
                host: instance.host.as_ref() as &dyn PluginHost,
                now: call.now,
                turn_settled: call.turn_settled,
                trigger_messages: call.trigger_messages,
            };
            let outcome = catch_unwind(AssertUnwindSafe(|| instance.plugin.on_thread_hook(&ctx)));
            let generation = set.generation;
            let still_current = {
                let state = core
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.bots.get(&call.thread.bot_id).is_some_and(|current| {
                    current.generation == generation && current.find(&plugin_id).is_some()
                })
            };
            if !still_current {
                // Discard results from an old generation/removed plugin.
                continue;
            }
            let manifest = instance.plugin.manifest();
            let (outcome, failed, diagnostic) = match outcome {
                Ok(outcome) => (outcome, false, None),
                Err(_) => (
                    HookOutcome::Empty,
                    true,
                    Some("plugin hook panicked and was isolated".to_owned()),
                ),
            };
            if let Some(diagnostic) = &diagnostic {
                let mut state = core
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.record_diagnostic(PluginDiagnostic::new(
                    plugin_id.clone(),
                    diagnostic.clone(),
                ));
            }
            results.push(PluginHookResult {
                plugin_id: plugin_id.as_str().to_owned(),
                outcome,
                allowed_core_blocks: manifest.allowed_core_blocks.clone(),
                failed,
                diagnostic,
            });
        }
        results
    }
}
