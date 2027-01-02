//! Core implementation of the ThreadPluginRuntime bridge.
//!
//! Spec: docs/architecture/plugins.md

use crate::core::Core;
use crate::plugins::PluginGeneration;
use agos_domain::{BotId, ForkRestore, LogicalHistory, PluginId};
use agos_model::SystemSection;
use agos_plugin::{
    Capability, PluginDiagnostic, PluginError, PluginHost, ThreadHookCtx, ThreadHookStage,
};
use agos_thread::plugin_hooks::{ForkPointView, HookOutcome, PluginHookResult, PluginRequestView};
use agos_thread::{
    ThreadHookCall, ThreadHookMask, ThreadInfoView, ThreadLifecycleEvent, ThreadPluginRuntime,
    ToolSource,
};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

struct CorePluginRequestView {
    snapshot: Arc<PluginGeneration>,
}

impl PluginRequestView for CorePluginRequestView {
    fn system_sections(&self, history: &LogicalHistory) -> Vec<SystemSection> {
        for instance in &self.snapshot.plugins {
            instance.plugin.observe_system_history(history);
        }
        self.snapshot.system_sections.to_vec()
    }

    fn tool_sources(&self) -> Vec<Arc<dyn ToolSource>> {
        self.snapshot.tool_sources.clone()
    }
}

impl ThreadPluginRuntime for Core {
    fn request_view(&self, bot_id: &BotId) -> Option<Arc<dyn PluginRequestView>> {
        if self.bot_deleted(bot_id) {
            return None;
        }
        let set = self.plugin_set_for_bot(bot_id);
        Some(Arc::new(CorePluginRequestView {
            snapshot: set.snapshot,
        }))
    }

    fn system_sections(&self, bot_id: &BotId) -> Vec<SystemSection> {
        if self.bot_deleted(bot_id) {
            return Vec::new();
        }
        let set = self.plugin_set_for_bot(bot_id);
        set.snapshot.system_sections.to_vec()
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
        for instance in &set.snapshot.plugins {
            instance.plugin.observe_system_history(history);
        }
        set.snapshot.system_sections.to_vec()
    }

    fn tool_sources(&self, bot_id: &BotId) -> Vec<Arc<dyn ToolSource>> {
        if self.bot_deleted(bot_id) {
            return Vec::new();
        }
        let set = self.plugin_set_for_bot(bot_id);
        set.snapshot.tool_sources.clone()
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
        let expected_instances: Vec<(PluginId, u64)> = set
            .plugins
            .iter()
            .map(|instance| {
                (
                    instance.registration.plugin_id.clone(),
                    instance.host.instance_id,
                )
            })
            .collect();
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
        core.set_staged_thread_masks(
            &thread.bot_id,
            &thread.thread_id,
            set.generation,
            &expected_instances,
            &staged,
        )
        .inspect_err(|error| {
            let mut state = core
                .plugin_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.record_diagnostic(PluginDiagnostic::new(
                PluginId::core(),
                format!("thread lifecycle {event} masks rejected: {error}"),
            ));
        })?;
        Ok(())
    }

    fn has_registered_hook(
        &self,
        bot_id: &BotId,
        thread_id: &agos_domain::ThreadId,
        stage: ThreadHookStage,
    ) -> bool {
        let state = self
            .plugin_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(set) = state.bots.get(bot_id) else {
            return false;
        };
        if set.plugins.is_empty() {
            return false;
        }
        let Some(masks) = state.thread_masks.get(&(bot_id.clone(), thread_id.clone())) else {
            return false;
        };
        set.plugins.iter().any(|instance| {
            masks
                .get(instance.registration.plugin_id.as_str())
                .is_some_and(|mask| mask.contains(stage))
        })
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
                special_blocks: manifest.capabilities.contains(&Capability::SpecialBlocks),
                failed,
                diagnostic,
            });
        }
        results
    }
}
