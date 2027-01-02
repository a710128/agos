//! Controlled plugin host implementation for one (Bot, plugin) instance.
//!
//! Spec: docs/architecture/plugins.md

use crate::core::Core;
use crate::error::KernelError;
use agos_domain::{
    BotId, CoreHookExecution, CoreHookOwner, GateId, HistoryQuery, HistorySnapshot, IdGenerator,
    JsonValue, LogicalHistory, MessageId, PluginId, ThreadId, Timestamp, TurnSettled,
};
use agos_model::ModelDriver;
use agos_plugin::{
    EnqueueOptions, HookLedgerQuery, OwnBlockQuery, PluginBlockDraft, PluginBlockView,
    PluginDiagnostic, PluginError, PluginErrorKind, PluginHost,
};
use agos_thread::{
    ForkPoint, GateOutcome, HostError, OpaqueRow, SpawnError, TaskSpec, ThreadHookMask,
    ThreadInfoView, TimerKey, WakeInput,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// Explicit lifecycle phase of one plugin host instance.
///
/// Mutating host actions require [`PluginPhase::Committed`]; `Open`,
/// `Lifecycle`, and `Closing` reject them with `Conflict` (data directory access
/// remains available while the Bot is live and the instance is not closing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum PluginPhase {
    Open = 0,
    Lifecycle = 1,
    Committed = 2,
    Closing = 3,
}

impl PluginPhase {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Open,
            1 => Self::Lifecycle,
            2 => Self::Committed,
            _ => Self::Closing,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Lifecycle => "lifecycle",
            Self::Committed => "committed",
            Self::Closing => "closing",
        }
    }
}

/// Concrete controlled host handed to one `(Bot, plugin)` instance.
pub(crate) struct PluginHostImpl {
    pub(crate) core: Weak<Core>,
    pub(crate) bot_id: BotId,
    pub(crate) plugin_id: PluginId,
    pub(crate) config: JsonValue,
    pub(crate) data_dir: PathBuf,
    pub(crate) ids: Arc<dyn IdGenerator>,
    pub(crate) phase: Arc<AtomicU8>,
    pub(crate) lifecycle_scoped: bool,
    pub(crate) instance_id: u64,
}
fn plugin_instance_is_current(
    state: &crate::plugins::PluginState,
    bot_id: &BotId,
    plugin_id: &PluginId,
    instance_id: u64,
) -> bool {
    state
        .bots
        .get(bot_id)
        .and_then(|set| set.find(plugin_id))
        .is_some_and(|instance| {
            instance.host.instance_id == instance_id
                && instance.host.phase() == PluginPhase::Committed
        })
}

impl PluginHostImpl {
    pub(crate) fn base_phase(&self) -> PluginPhase {
        PluginPhase::from_u8(self.phase.load(Ordering::SeqCst))
    }

    pub(crate) fn phase(&self) -> PluginPhase {
        let base = self.base_phase();
        if base == PluginPhase::Closing {
            PluginPhase::Closing
        } else if self.lifecycle_scoped {
            PluginPhase::Lifecycle
        } else {
            base
        }
    }

    pub(crate) fn set_phase(&self, phase: PluginPhase) {
        self.phase.store(phase as u8, Ordering::SeqCst);
    }

    /// Build a lifecycle-scoped host view sharing this instance phase and
    /// identity. It rejects mutating host actions while `on_thread_lifecycle`
    /// runs, and shares Closing so in-flight callbacks observe deactivation.
    pub(crate) fn lifecycle_host(self: &Arc<Self>) -> Arc<Self> {
        Arc::new(Self {
            core: self.core.clone(),
            bot_id: self.bot_id.clone(),
            plugin_id: self.plugin_id.clone(),
            config: self.config.clone(),
            data_dir: self.data_dir.clone(),
            ids: Arc::clone(&self.ids),
            phase: Arc::clone(&self.phase),
            lifecycle_scoped: true,
            instance_id: self.instance_id,
        })
    }

    fn core(&self) -> Result<Arc<Core>, HostError> {
        self.core
            .upgrade()
            .ok_or_else(|| HostError::Internal("kernel core is shutting down".to_owned()))
    }
    fn ensure_committed(&self) -> Result<(), HostError> {
        let phase = self.phase();
        if phase != PluginPhase::Committed {
            return Err(HostError::Conflict(format!(
                "plugin instance is not committed (phase {})",
                phase.as_str()
            )));
        }
        Ok(())
    }
    fn ensure_live_bot(&self, core: &Core) -> Result<(), HostError> {
        if core.bot_deleted(&self.bot_id) {
            return Err(HostError::Conflict("bot is deleted".to_owned()));
        }
        Ok(())
    }
    fn check_thread_owned(
        &self,
        core: &Core,
        thread: &ThreadId,
    ) -> Result<ThreadInfoView, HostError> {
        self.ensure_live_bot(core)?;
        let Some(meta) = core.thread_meta(thread) else {
            return Err(HostError::NotFound);
        };
        if meta.bot_id != self.bot_id {
            return Err(HostError::Conflict("cross-bot thread access".to_owned()));
        }
        if let Some(live) = core.registry_get(thread) {
            return Ok(live.info_view());
        }
        core.storage_thread_info(thread)
            .map_err(|error| HostError::Internal(error.to_string()))?
            .ok_or(HostError::NotFound)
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
        if self.phase() == PluginPhase::Closing {
            return Err(PluginError::new(
                PluginErrorKind::Forbidden,
                "closing plugin instance refuses data access",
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
        self.ensure_live_bot(&core)?;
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
        if let Some(live) = core.registry_get(thread) {
            let history = live.logical_history_for_host();
            let mut page = agos_domain::filter_history(&history, &query);
            for message in &mut page.messages {
                if &message.thread_id != thread {
                    *message = message.with_thread_id(thread.clone());
                }
            }
            return Ok(HistorySnapshot {
                thread_id: thread.clone(),
                page,
            });
        }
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
        query: &OwnBlockQuery,
    ) -> Result<Vec<PluginBlockView>, HostError> {
        let core = self.core()?;
        if core.bot_deleted(&self.bot_id) {
            return Err(HostError::Conflict("bot is deleted".to_owned()));
        }
        self.check_thread_owned(&core, thread)?;
        if query.limit == Some(0) {
            return Ok(Vec::new());
        }
        let history = <Core as agos_thread::HookHost>::full_history(&core, &self.bot_id, thread)?;
        let mut views = Vec::new();
        for message in history.iter_messages() {
            for block in &message.content {
                let agos_domain::ContentBlock::Special(special) = block else {
                    continue;
                };
                let agos_domain::SpecialPayload::Plugin(payload) = &special.payload else {
                    continue;
                };
                if payload.plugin_id != self.plugin_id.as_str() {
                    continue;
                }
                if let Some(kind) = &query.plugin_kind
                    && &payload.plugin_kind != kind
                {
                    continue;
                }
                views.push(PluginBlockView {
                    message_id: message.id.clone(),
                    plugin_id: self.plugin_id.clone(),
                    plugin_kind: payload.plugin_kind.clone(),
                    format_version: special.format_version,
                    marker: special.marker.clone(),
                    body: payload.body.clone(),
                    data: payload.data.clone(),
                });
                if query.limit.is_some_and(|limit| views.len() >= limit) {
                    return Ok(views);
                }
            }
        }
        Ok(views)
    }
    fn hook_ledger(
        &self,
        thread: &ThreadId,
        query: &HookLedgerQuery,
    ) -> Result<Vec<CoreHookExecution>, HostError> {
        let core = self.core()?;
        self.check_thread_owned(&core, thread)?;
        let mut records = if let Some(live) = core.registry_get(thread) {
            live.core_ledger_for_host()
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
        self.ensure_live_bot(&core)?;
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
        self.ensure_committed()?;
        self.check_thread_owned(&core, thread)?;
        core.merge_thread_mask(&self.bot_id, thread, &self.plugin_id, mask);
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
        self.ensure_committed()?;
        self.check_thread_owned(&core, thread)?;
        core.subtract_thread_mask(&self.bot_id, thread, &self.plugin_id, mask);
        Ok(())
    }
    fn enqueue_plugin_block(
        &self,
        thread: &ThreadId,
        draft: PluginBlockDraft,
        opts: EnqueueOptions,
    ) -> Result<MessageId, HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::SpecialBlocks) {
            return Err(HostError::Conflict(
                "plugin lacks SpecialBlocks capability".to_owned(),
            ));
        }
        self.ensure_committed()?;
        let Some(meta) = core.thread_meta(thread) else {
            return Err(HostError::NotFound);
        };
        if meta.bot_id != self.bot_id {
            return Err(HostError::Conflict("cross-bot thread access".to_owned()));
        }
        let lock = core.bot_lifecycle_lock(&self.bot_id);
        let _guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
        if live.lifecycle_state() != agos_thread::LifecycleState::Active {
            return Err(HostError::Conflict("thread is not active".to_owned()));
        }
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
        let plugin_id = self.plugin_id.as_str().to_owned();
        let block =
            agos_domain::build_plugin_block(&plugin_id, draft.plugin_kind, &draft.body, draft.data)
                .map_err(|error| HostError::Invalid(error.to_string()))?;
        let id = core.ids().next_message_id();
        let item = agos_domain::InboxItem::from_parts(
            id.clone(),
            agos_domain::ItemType::Synthetic,
            opts.delivery,
            opts.wake,
            agos_domain::MessageSource::Plugin { plugin_id },
            vec![agos_domain::ContentBlock::special(block)],
            "",
            None,
            core.now(),
        );
        agos_domain::validate_special_inbox_item(&item)
            .map_err(|error| HostError::Invalid(error.to_string()))?;
        live.submit_command(agos_thread::ThreadCommand::EnqueueInbox { item });
        Ok(id)
    }
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError> {
        let core = self.core()?;
        if !core.plugin_has_capability(&self.plugin_id, agos_plugin::Capability::InternalTasks) {
            return Err(HostError::Conflict(
                "plugin lacks InternalTasks capability".to_owned(),
            ));
        }
        self.ensure_committed()?;
        self.ensure_live_bot(&core)?;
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
        // Task-control action: requires a committed instance even though the
        // capture itself is read-only; lifecycle callbacks and closing
        // instances cannot capture fork points.
        self.ensure_committed()?;
        self.check_thread_owned(&core, thread)?;
        let live = core.registry_get(thread).ok_or(HostError::NotFound)?;
        live.try_capture_fork_point()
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
        self.ensure_committed()?;
        self.ensure_live_bot(&core)?;
        core.spawn_task_thread_at_owned(point, spec, Some(self.plugin_id.clone()))
            .map_err(map_kernel_to_host)
    }
    fn wake_thread(&self, thread: &ThreadId, input: WakeInput) -> Result<(), HostError> {
        let core = self.core()?;
        self.ensure_committed()?;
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
        self.ensure_committed()?;
        self.check_thread_owned(&core, thread)?;
        <Core as agos_thread::HookHost>::interrupt_thread(&core, thread)
    }
    fn retire_thread(&self, thread: &ThreadId) -> Result<(), HostError> {
        let core = self.core()?;
        self.ensure_committed()?;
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
        self.ensure_committed()?;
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
        self.ensure_committed()?;
        self.ensure_live_bot(&core)?;
        let weak_core = Arc::downgrade(&core);
        let bot_id = self.bot_id.clone();
        let plugin_id = self.plugin_id.clone();
        let instance_id = self.instance_id;
        let key_slot: Arc<Mutex<(Option<TimerKey>, bool)>> = Arc::new(Mutex::new((None, false)));
        let slot_for_callback = Arc::clone(&key_slot);
        let guarded = Box::new(move || {
            let Some(core) = weak_core.upgrade() else {
                return;
            };
            let fired_key = {
                let mut slot = slot_for_callback
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if slot.0.is_none() {
                    slot.1 = true;
                    None
                } else {
                    slot.0
                }
            };
            if let Some(key) = fired_key {
                remove_owned_timer(&core, &bot_id, &plugin_id, key);
            }
            let current = {
                let state = core
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                plugin_instance_is_current(&state, &bot_id, &plugin_id, instance_id)
            };
            if current && !core.bot_deleted(&bot_id) {
                callback();
            }
        });
        let key = <Core as agos_thread::HookHost>::schedule_callback(&core, at, guarded)?;
        let owner = (self.bot_id.clone(), self.plugin_id.as_str().to_owned());
        let mut slot = key_slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        slot.0 = Some(key);
        if !slot.1 {
            let mut state = core
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.owned_timers.entry(owner).or_default().insert(key);
        }
        Ok(key)
    }
    fn cancel_callback(&self, key: TimerKey) -> bool {
        let Ok(core) = self.core() else {
            return false;
        };
        if self.ensure_committed().is_err() || self.ensure_live_bot(&core).is_err() {
            return false;
        }
        remove_owned_timer(&core, &self.bot_id, &self.plugin_id, key);
        <Core as agos_thread::HookHost>::cancel_callback(&core, key)
    }
    fn spawn_blocking(&self, f: agos_thread::BoxedTask) -> Result<(), SpawnError> {
        let core = self
            .core()
            .map_err(|error| SpawnError::Rejected(error.to_string()))?;
        if self.ensure_committed().is_err() {
            return Err(SpawnError::Rejected(
                "plugin instance is not committed".to_owned(),
            ));
        }
        if self.ensure_live_bot(&core).is_err() {
            return Err(SpawnError::Rejected("bot is deleted".to_owned()));
        }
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
}
fn remove_owned_timer(core: &Core, bot_id: &BotId, plugin_id: &PluginId, key: TimerKey) {
    let owner = (bot_id.clone(), plugin_id.as_str().to_owned());
    let mut state = core
        .plugin_state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(timers) = state.owned_timers.get_mut(&owner) {
        timers.remove(&key);
        if timers.is_empty() {
            state.owned_timers.remove(&owner);
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{DeterministicIdGenerator, PluginVersion};
    use agos_plugin::{BotPlugin, PluginManifest};
    use std::collections::BTreeSet;

    struct DummyPlugin {
        manifest: PluginManifest,
    }

    impl BotPlugin for DummyPlugin {
        fn manifest(&self) -> &PluginManifest {
            &self.manifest
        }
        fn on_thread_lifecycle(
            &self,
            _ctx: &agos_plugin::ThreadLifecycleCtx,
            _reg: &mut dyn agos_plugin::ThreadHookRegistrar,
        ) -> Result<(), PluginError> {
            Ok(())
        }
        fn on_thread_hook(
            &self,
            _ctx: &agos_plugin::ThreadHookCtx<'_>,
        ) -> agos_plugin::HookOutcome {
            agos_plugin::HookOutcome::Empty
        }
        fn startup(&self, _ctx: &agos_plugin::BotStartupCtx) -> Result<(), PluginError> {
            Ok(())
        }
        fn on_bot_deleted(&self, _ctx: &agos_plugin::BotDeleteCtx) {}
        fn shutdown(&self, _ctx: &agos_plugin::ShutdownCtx) -> Result<(), PluginError> {
            Ok(())
        }
    }

    fn instance(id: &str, instance_id: u64) -> Arc<crate::plugins::BotPluginInstance> {
        let plugin_id = PluginId::new(id).unwrap();
        let manifest = PluginManifest::new(
            plugin_id.clone(),
            PluginVersion::new(1, 0, 0),
            BTreeSet::new(),
            BTreeSet::new(),
        );
        let host = Arc::new(PluginHostImpl {
            core: Weak::new(),
            bot_id: BotId::parse("bot_018f0000-0000-7000-8000-000000000001").unwrap(),
            plugin_id: plugin_id.clone(),
            config: JsonValue::Null,
            data_dir: PathBuf::new(),
            ids: Arc::new(DeterministicIdGenerator::new(1_700_000_000_000)),
            phase: Arc::new(AtomicU8::new(PluginPhase::Committed as u8)),
            lifecycle_scoped: false,
            instance_id,
        });
        Arc::new(crate::plugins::BotPluginInstance {
            registration: agos_domain::BotPluginRegistration::new(
                plugin_id,
                PluginVersion::new(1, 0, 0),
                JsonValue::Null,
            ),
            plugin: Arc::new(DummyPlugin { manifest }),
            host,
            sections: Vec::new(),
            tool_source: None,
        })
    }

    #[test]
    fn inv_plg_2_stale_callback_instance_guard_rejects_old_instance_after_reregister() {
        let bot_id = BotId::parse("bot_018f0000-0000-7000-8000-000000000001").unwrap();
        let plugin_id = PluginId::new("probe").unwrap();
        let mut state = crate::plugins::PluginState::default();
        let mut set = crate::plugins::BotPluginSet::default();
        set.plugins.push(instance("probe", 7));
        set.materialize(1);
        state.bots.insert(bot_id.clone(), set);
        assert!(plugin_instance_is_current(&state, &bot_id, &plugin_id, 7));
        assert!(!plugin_instance_is_current(&state, &bot_id, &plugin_id, 8));
        // Re-register same id with a new instance id: old callback guard is stale.
        let mut set = crate::plugins::BotPluginSet::default();
        set.plugins.push(instance("probe", 9));
        set.materialize(2);
        state.bots.insert(bot_id.clone(), set.clone());
        assert!(!plugin_instance_is_current(&state, &bot_id, &plugin_id, 7));
        assert!(plugin_instance_is_current(&state, &bot_id, &plugin_id, 9));
        // Closing phase is rejected even while the instance is still in the set.
        set.plugins[0].host.set_phase(PluginPhase::Closing);
        set.materialize(2);
        state.bots.insert(bot_id.clone(), set.clone());
        assert!(!plugin_instance_is_current(&state, &bot_id, &plugin_id, 9));
        // Unregister removes the instance entirely.
        state.bots.remove(&bot_id);
        assert!(!plugin_instance_is_current(&state, &bot_id, &plugin_id, 9));
    }
}
