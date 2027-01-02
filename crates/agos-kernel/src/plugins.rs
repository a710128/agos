//! Kernel plugin manager: registry, Bot plugin sets/generations, PluginHost,
//! and the ThreadPluginRuntime bridge.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/kernel.md

use crate::core::Core;
use crate::error::KernelError;
use crate::plugin_host::{PluginHostImpl, PluginPhase};
use agos_bot::{CloseOp, CloseRequest};
use agos_domain::{
    BotEventBatch, BotId, BotPluginRegisteredPayload, BotPluginRegistration,
    BotPluginUnregisteredPayload, EventEnvelope, EventPayload, ForkRestore, PluginId, ThreadId,
    Timestamp, ToolCallId,
};
use agos_model::SystemSection;
pub(crate) use agos_plugin::ShutdownReason;
use agos_plugin::{
    BotDeleteCtx, BotPlugin, BotStartupCtx, PluginDiagnostic, PluginError, PluginErrorKind,
    PluginFactory, PluginHost, PluginManifest, PluginOpenCtx, PluginOpenError, PluginOpenMode,
    PluginRegistry, ShutdownCtx, ThreadHookCtx, ThreadHookRegistrar, ThreadLifecycleCtx,
};
use agos_thread::plugin_hooks::{ForkPointView, HookOutcome};
use agos_thread::{
    ThreadHookMask, ThreadHookStage, ThreadInfoView, ThreadLifecycleEvent, TimerKey, ToolSource,
    WorkCounts,
};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

type PluginOpenValidation = (Vec<SystemSection>, Option<Arc<dyn ToolSource>>);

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
    pub(crate) sections: Vec<SystemSection>,
    pub(crate) tool_source: Option<Arc<dyn ToolSource>>,
}
/// Materialized immutable snapshot for one Bot plugin generation.
pub(crate) struct PluginGeneration {
    pub(crate) system_sections: Arc<[SystemSection]>,
    pub(crate) tool_sources: Vec<Arc<dyn ToolSource>>,
    pub(crate) plugins: Vec<Arc<BotPluginInstance>>,
}
impl Default for PluginGeneration {
    fn default() -> Self {
        Self {
            system_sections: Arc::from(Vec::new()),
            tool_sources: Vec::new(),
            plugins: Vec::new(),
        }
    }
}
/// Current ordered plugin set + generation for one Bot.
#[derive(Clone, Default)]
pub(crate) struct BotPluginSet {
    pub(crate) generation: u64,
    pub(crate) plugins: Vec<Arc<BotPluginInstance>>,
    pub(crate) snapshot: Arc<PluginGeneration>,
}
impl BotPluginSet {
    pub(crate) fn find(&self, plugin_id: &PluginId) -> Option<Arc<BotPluginInstance>> {
        self.plugins
            .iter()
            .find(|instance| &instance.registration.plugin_id == plugin_id)
            .cloned()
    }
    pub(crate) fn materialize(&mut self, generation: u64) {
        self.generation = generation;
        let mut sections: Vec<SystemSection> = Vec::new();
        let mut sources: Vec<Arc<dyn ToolSource>> = Vec::new();
        for instance in &self.plugins {
            sections.extend(instance.sections.iter().cloned());
            if let Some(source) = &instance.tool_source {
                sources.push(Arc::new(crate::tools::CachedToolSource::new(Arc::clone(
                    source,
                ))));
            }
        }
        self.snapshot = Arc::new(PluginGeneration {
            system_sections: Arc::from(sections),
            tool_sources: sources,
            plugins: self.plugins.clone(),
        });
    }
    pub(crate) fn set_phase(&self, phase: PluginPhase) {
        for instance in &self.plugins {
            instance.host.set_phase(phase);
        }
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
        }
    }
}
impl PluginState {
    pub(crate) fn record_diagnostic(&mut self, diagnostic: PluginDiagnostic) {
        if self.diagnostics.len() >= 256 {
            self.diagnostics.remove(0);
        }
        self.diagnostics.push(diagnostic);
    }
}
static NEXT_PLUGIN_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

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
    pub(crate) fn plugin_data_dir(&self, bot_id: &BotId, plugin_id: &PluginId) -> PathBuf {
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
    pub(crate) fn plugin_has_capability(
        &self,
        plugin_id: &PluginId,
        capability: agos_plugin::Capability,
    ) -> bool {
        self.manifest_for_plugin(plugin_id)
            .is_some_and(|manifest| manifest.capabilities.contains(&capability))
    }
    pub(crate) fn bot_plugin_factory(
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
    pub(crate) fn make_plugin_host(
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
            phase: Arc::new(AtomicU8::new(PluginPhase::Open as u8)),
            lifecycle_scoped: false,
            instance_id: NEXT_PLUGIN_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_plugin_instance(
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
                    sections: Vec::new(),
                    tool_source: None,
                }));
            }
        };
        // Static contributions and capability validation. Any failure after
        // open must shut the already-opened plugin down (releasing business
        // business resources) before returning the error.
        let validation = (|| -> Result<PluginOpenValidation, KernelError> {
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
                for section in &existing.sections {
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
            let tool_source =
                catch_unwind(AssertUnwindSafe(|| plugin.tool_source())).map_err(|_| {
                    KernelError::Plugin(PluginError::new(
                        PluginErrorKind::OpenFailed,
                        "tool_source panicked",
                    ))
                })?;
            if tool_source.is_some()
                && !manifest
                    .capabilities
                    .contains(&agos_plugin::Capability::ToolProvider)
            {
                return Err(KernelError::Plugin(PluginError::invalid_config(
                    "plugin contributed tool_source without ToolProvider capability",
                )));
            }
            Ok((sections, tool_source))
        })();
        match validation {
            Ok((sections, tool_source)) => Ok(Arc::new(BotPluginInstance {
                registration,
                plugin,
                host,
                sections,
                tool_source,
            })),
            Err(error) => {
                self.shutdown_uncommitted_plugin(bot_id, &plugin, &host);
                Err(error)
            }
        }
    }

    fn shutdown_uncommitted_plugin(
        &self,
        bot_id: &BotId,
        plugin: &Arc<dyn BotPlugin>,
        host: &Arc<PluginHostImpl>,
    ) {
        host.set_phase(PluginPhase::Closing);
        let ctx = ShutdownCtx {
            bot_id: bot_id.clone(),
            host: Arc::clone(host) as Arc<dyn PluginHost>,
            reason: ShutdownReason::PluginUnregistered,
        };
        let _ = catch_unwind(AssertUnwindSafe(|| plugin.shutdown(&ctx)));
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
                self.abort_opened_instance(bot_id, instance, ShutdownReason::BotDeleted);
            }
            return Err(error);
        }
        let generation = self.alloc_generation();
        set.materialize(generation);
        Ok(set)
    }
    pub(crate) fn alloc_generation(&self) -> u64 {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let generation = state.next_generation;
        state.next_generation = state.next_generation.saturating_add(1);
        generation
    }
    pub(crate) fn install_bot_plugin_set(&self, bot_id: BotId, set: BotPluginSet) {
        let gate = self.bot_lifecycle_lock(&bot_id);
        let _gate_guard = gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
        set.set_phase(PluginPhase::Committed);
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
                    self.abort_opened_instance(bot_id, instance, ShutdownReason::ServiceShutdown);
                }
                return Err(error);
            }
            let generation = self.alloc_generation();
            set.materialize(generation);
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
    pub(crate) fn plugin_owned_timer_count(&self, bot_id: &BotId, plugin_id: &PluginId) -> usize {
        self.plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owned_timers
            .get(&(bot_id.clone(), plugin_id.as_str().to_owned()))
            .map_or(0, BTreeSet::len)
    }

    /// Validate that all lifecycle participants are still current in the same
    /// Bot plugin generation and not Closing, then commit staged thread masks.
    pub(crate) fn set_staged_thread_masks(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        generation: u64,
        expected_instances: &[(PluginId, u64)],
        staged_masks: &[(PluginId, ThreadHookMask)],
    ) -> Result<(), PluginError> {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(current) = state.bots.get(bot_id) else {
            return Err(PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "bot plugin set disappeared during thread lifecycle",
            ));
        };
        if current.generation != generation {
            return Err(PluginError::new(
                PluginErrorKind::LifecycleFailed,
                "bot plugin generation changed during thread lifecycle",
            ));
        }
        for (plugin_id, instance_id) in expected_instances {
            let Some(instance) = current.find(plugin_id) else {
                return Err(PluginError::new(
                    PluginErrorKind::LifecycleFailed,
                    format!("plugin {plugin_id} was removed during thread lifecycle"),
                ));
            };
            if instance.host.instance_id != *instance_id
                || !matches!(
                    instance.host.base_phase(),
                    PluginPhase::Open | PluginPhase::Committed
                )
            {
                return Err(PluginError::new(
                    PluginErrorKind::LifecycleFailed,
                    format!("plugin {plugin_id} is no longer active during thread lifecycle"),
                ));
            }
        }
        for (plugin_id, mask) in staged_masks {
            set_thread_mask_in_state(&mut state, bot_id, thread_id, plugin_id, *mask);
        }
        Ok(())
    }

    pub(crate) fn plugin_registrar_for_thread(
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
    pub(crate) fn merge_thread_mask(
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
        let current = state
            .thread_masks
            .get(&(bot_id.clone(), thread_id.clone()))
            .and_then(|masks| masks.get(plugin_id.as_str()))
            .copied()
            .unwrap_or_default();
        set_thread_mask_in_state(
            &mut state,
            bot_id,
            thread_id,
            plugin_id,
            current.union(mask),
        );
    }

    pub(crate) fn subtract_thread_mask(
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
        let current = state
            .thread_masks
            .get(&(bot_id.clone(), thread_id.clone()))
            .and_then(|masks| masks.get(plugin_id.as_str()))
            .copied()
            .unwrap_or_default();
        set_thread_mask_in_state(
            &mut state,
            bot_id,
            thread_id,
            plugin_id,
            current.difference(mask),
        );
    }

    pub(crate) fn remove_thread_masks(&self, bot_id: &BotId, thread_id: &ThreadId) {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        remove_thread_masks_in_state(&mut state, bot_id, thread_id);
    }

    pub(crate) fn plugin_thread_closed(&self, bot_id: &BotId, thread_id: &ThreadId) {
        self.remove_thread_masks(bot_id, thread_id);
    }

    pub(crate) fn had_prior_registration(&self, bot_id: &BotId, plugin_id: &PluginId) -> bool {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .ever_registered
            .contains(&(bot_id.clone(), plugin_id.as_str().to_owned()))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn invoke_instance_lifecycle(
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
            host: instance.host.lifecycle_host() as Arc<dyn PluginHost>,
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

    pub(crate) fn abort_opened_instance(
        &self,
        bot_id: &BotId,
        instance: &Arc<BotPluginInstance>,
        reason: ShutdownReason,
    ) {
        instance.host.set_phase(PluginPhase::Closing);
        let ctx = ShutdownCtx {
            bot_id: bot_id.clone(),
            host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
            reason,
        };
        let _ = catch_unwind(AssertUnwindSafe(|| instance.plugin.shutdown(&ctx)));
    }

    pub(crate) fn remove_plugin_masks(&self, bot_id: &BotId, plugin_id: &PluginId) {
        let mut state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let keys: Vec<ThreadId> = state
            .thread_masks
            .keys()
            .filter(|(mask_bot, _)| mask_bot == bot_id)
            .map(|(_, thread_id)| thread_id.clone())
            .collect();
        for thread_id in keys {
            set_thread_mask_in_state(
                &mut state,
                bot_id,
                &thread_id,
                plugin_id,
                ThreadHookMask::empty(),
            );
        }
    }

    /// Mark one plugin instance closing and cancel its resources. All
    /// rollback/cleanup/shutdown paths must invalidate the host phase before
    /// cancelling owned work so lane hooks cannot create new side effects.
    pub(crate) fn deactivate_instance(
        &self,
        bot_id: &BotId,
        instance: &Arc<BotPluginInstance>,
        reason: &str,
    ) {
        instance.host.set_phase(PluginPhase::Closing);
        self.cleanup_plugin_resources(bot_id, &instance.registration.plugin_id, reason);
    }

    /// Mark all current plugin instances of a Bot closing without cancelling
    /// resources yet (used before Bot delete cancellation cascades).
    pub(crate) fn mark_bot_instances_closing(&self, bot_id: &BotId) {
        let set = self.plugin_set_for_bot(bot_id);
        for instance in set.plugins {
            instance.host.set_phase(PluginPhase::Closing);
        }
    }

    pub(crate) fn cleanup_plugin_resources(
        &self,
        bot_id: &BotId,
        plugin_id: &PluginId,
        reason: &str,
    ) {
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
        let owned: Vec<ThreadId> = {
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
        let instance = self.plugin_set_for_bot(bot_id).find(plugin_id);
        if let Some(instance) = &instance {
            instance.host.set_phase(PluginPhase::Closing);
        }
        for thread_id in &owned {
            if let Some(instance) = &instance {
                let _ = instance.plugin.cancel_thread_work(thread_id, reason, false);
            }
            let _ = <Core as agos_thread::HookHost>::interrupt_thread(self, thread_id);
            let ephemeral = self
                .thread_meta(thread_id)
                .is_some_and(|meta| meta.kind.is_ephemeral());
            if ephemeral {
                if let Some(retired_bot) = self.retire_ephemeral_id(thread_id) {
                    self.converge_closed_pairs(&[(thread_id.clone(), retired_bot)]);
                }
            } else {
                self.close_durable_thread(
                    &CloseRequest::new(thread_id.clone(), CloseOp::Delete)
                        .with_reason(reason.to_owned()),
                );
            }
        }
        self.remove_plugin_masks(bot_id, plugin_id);
    }

    pub(crate) fn register_bot_plugin_internal(
        self: &Arc<Self>,
        bot_id: &BotId,
        registration: BotPluginRegistration,
    ) -> Result<(), KernelError> {
        self.ensure_accepting()?;
        let lock = self.bot_admin_lock(bot_id);
        let _guard = lock.lock();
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
        // Pre-commit Attached lifecycle and commit are serialized with thread
        // creation through the short admission gate. Lifecycle callbacks here
        // run in a Lifecycle-scoped host (base phase Open until commit), so
        // host mutations fail without lane waits.
        let attached_masks: Vec<(ThreadId, ThreadHookMask)>;
        let previous_record_plugins: Vec<BotPluginRegistration>;
        {
            let gate = self.bot_lifecycle_lock(bot_id);
            let _gate_guard = gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let threads: Vec<ThreadInfoView> = {
                let registry = self
                    .threads
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut views: Vec<ThreadInfoView> = registry
                    .values()
                    .filter(|thread| thread.bot_id() == bot_id)
                    .map(|thread| thread.info_view())
                    .collect();
                views.sort_by(|left, right| left.thread_id.as_str().cmp(right.thread_id.as_str()));
                views
            };
            let mut masks: Vec<(ThreadId, ThreadHookMask)> = Vec::new();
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
                    Ok(mask) => masks.push((info.thread_id, mask)),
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
            attached_masks = masks;
            let mut new_set = existing.clone();
            new_set.plugins.push(Arc::clone(&instance));
            let generation = self.alloc_generation();
            new_set.materialize(generation);
            let plugins = self
                .bot_record(bot_id)
                .map(|record| record.plugins)
                .unwrap_or_default();
            previous_record_plugins = plugins;
            self.apply_registration_commit(
                bot_id,
                &instance.registration,
                &attached_masks,
                new_set,
            );
            instance.host.set_phase(PluginPhase::Committed);
        }
        // Post-swap startup so owned tasks see the new generation; the gate is
        // released while startup runs (host actions need the short gate).
        // Roll back state (without emitting an event) if startup fails.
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
            self.deactivate_instance(bot_id, &instance, "plugin registration rollback");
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
        let event_result = EventEnvelope::for_bot(
            bot_id.clone(),
            now,
            EventPayload::BotPluginRegistered(BotPluginRegisteredPayload {
                plugin_id: registration.plugin_id.clone(),
                version: registration.version,
                config: registration.config.clone(),
            }),
        );
        let enqueue_result = BotEventBatch::new(bot_id.clone(), vec![event_result])
            .map_err(|error| KernelError::Batch(error.to_string()))
            .and_then(|batch| self.enqueue_bot_event_checked(batch));
        if let Err(error) = enqueue_result {
            self.deactivate_instance(bot_id, &instance, "plugin registration rollback");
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
        Ok(())
    }

    pub(crate) fn apply_registration_commit(
        &self,
        bot_id: &BotId,
        registration: &BotPluginRegistration,
        attached_masks: &[(ThreadId, ThreadHookMask)],
        new_set: BotPluginSet,
    ) {
        let gate = self.bot_lifecycle_lock(bot_id);
        let _gate_guard = gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (thread_id, mask) in attached_masks {
                set_thread_mask_in_state(
                    &mut state,
                    bot_id,
                    thread_id,
                    &registration.plugin_id,
                    *mask,
                );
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

    pub(crate) fn rollback_registration_commit(
        &self,
        bot_id: &BotId,
        registration: &BotPluginRegistration,
        attached_masks: &[(ThreadId, ThreadHookMask)],
        previous_set: BotPluginSet,
        previous_record_plugins: Vec<BotPluginRegistration>,
        had_prior: bool,
    ) {
        let gate = self.bot_lifecycle_lock(bot_id);
        let _gate_guard = gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        {
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (thread_id, _mask) in attached_masks {
                set_thread_mask_in_state(
                    &mut state,
                    bot_id,
                    thread_id,
                    &registration.plugin_id,
                    ThreadHookMask::empty(),
                );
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
        let lock = self.bot_admin_lock(bot_id);
        let _guard = lock.lock();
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
        let generation = self.alloc_generation();
        new_set.materialize(generation);
        let event = EventEnvelope::for_bot(
            bot_id.clone(),
            now,
            EventPayload::BotPluginUnregistered(BotPluginUnregisteredPayload {
                plugin_id: plugin_id.clone(),
            }),
        );
        let batch = BotEventBatch::new(bot_id.clone(), vec![event])
            .map_err(|error| KernelError::Batch(error.to_string()))?;
        self.enqueue_bot_event_checked(batch)?;
        // Stop this plugin's host mutations before cleanup cancels owned work.
        // Cleanup before state removal so the plugin set is still discoverable.
        // Admin lock is held, but the admission gate is free so lane hooks
        // can still call controlled host actions without ABBA deadlock.
        self.deactivate_instance(bot_id, &instance, "plugin unregistered");
        {
            let gate = self.bot_lifecycle_lock(bot_id);
            let _gate_guard = gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            {
                let mut state = self
                    .plugin_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.bots.insert(bot_id.clone(), new_set);
            }
            self.remove_plugin_masks(bot_id, plugin_id);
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

    pub(crate) fn shutdown_bot_plugins_ordered(
        &self,
        bot_id: &BotId,
        reason: ShutdownReason,
        reverse: bool,
    ) -> Result<(), KernelError> {
        let (set, timers) = {
            let gate = self.bot_lifecycle_lock(bot_id);
            let _gate_guard = gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut state = self
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            clear_bot_thread_masks_in_state(&mut state, bot_id);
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
            instance.host.set_phase(PluginPhase::Closing);
            if matches!(reason, ShutdownReason::BotDeleted) {
                let ctx = BotDeleteCtx {
                    bot_id: bot_id.clone(),
                    host: Arc::clone(&instance.host) as Arc<dyn PluginHost>,
                };
                let _ = catch_unwind(AssertUnwindSafe(|| instance.plugin.on_bot_deleted(&ctx)));
            }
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
        self.plugin_cancel_thread_work_for_bot(&meta.bot_id, thread_id, reason, wake)
    }

    pub(crate) fn plugin_cancel_thread_work_for_bot(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let set = self.plugin_set_for_bot(bot_id);
        let mut calls = Vec::new();
        for instance in set.plugins {
            calls.extend(instance.plugin.cancel_thread_work(thread_id, reason, wake));
        }
        calls
    }

    pub(crate) fn plugin_converge_closed_threads_for_bot(
        &self,
        bot_id: &BotId,
        closed: &[ThreadId],
    ) {
        let set = self.plugin_set_for_bot(bot_id);
        for instance in set.plugins {
            let _ = instance.plugin.converge_closed_threads(closed);
        }
    }
}

fn set_thread_mask_in_state(
    state: &mut PluginState,
    bot_id: &BotId,
    thread_id: &ThreadId,
    plugin_id: &PluginId,
    mask: ThreadHookMask,
) {
    if mask.is_empty() {
        let key = (bot_id.clone(), thread_id.clone());
        if let Some(entry) = state.thread_masks.get_mut(&key) {
            entry.remove(plugin_id.as_str());
            if entry.is_empty() {
                state.thread_masks.remove(&key);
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

fn remove_thread_masks_in_state(state: &mut PluginState, bot_id: &BotId, thread_id: &ThreadId) {
    state
        .thread_masks
        .remove(&(bot_id.clone(), thread_id.clone()));
}

fn clear_bot_thread_masks_in_state(state: &mut PluginState, bot_id: &BotId) {
    state
        .thread_masks
        .retain(|(mask_bot, _), _| mask_bot != bot_id);
}
