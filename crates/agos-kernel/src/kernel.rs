//! Thin kernel facade over two-phase assembled ports.
//!
//! Spec: docs/architecture/kernel.md

use crate::core::Core;
use crate::error::KernelError;
use crate::ports::{ForkFactory, HistoryPort, KernelAssemblyInput, KernelPorts};
use agos_bot::BotRecord;
use agos_domain::{
    BotId, Delivery, HistoryPage, HistoryQuery, HistorySnapshot, IdGenerator, InboxItem, MessageId,
    PluginId, SubscriptionId, ThreadId, ThreadOrigin, ToolCallId,
};
use agos_scheduler::SchedulerMetrics;
use agos_storage::StorageCounts;
use agos_thread::{
    Durability, ForkOptions, HookHost, IdleStatus, InboxError, LifecycleState, Ownership, Thread,
    ThreadHost,
};
use std::sync::Arc;
use std::time::Duration;

/// Thread visibility metadata derived from durability/task tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadVisibility {
    /// Public thread visible to protocol/server surfaces.
    Public,
    /// Internal task/ephemeral thread hidden from protocol surfaces.
    Internal,
}

impl ThreadVisibility {
    /// Whether this visibility is internal.
    pub fn is_internal(self) -> bool {
        matches!(self, Self::Internal)
    }
}

/// Snapshot description of a thread returned by [`Kernel::get_thread`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadInfo {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Optional thread title.
    pub title: Option<String>,
    /// Ownership parent thread identifier, if any.
    pub parent_thread_id: Option<ThreadId>,
    /// Thread base priority (0 highest, 255 lowest).
    pub priority: u8,
    /// Immutable thread origin (`User` chat vs `Automated` code fork/task).
    pub origin: ThreadOrigin,
    /// Durable lifecycle status.
    pub lifecycle: LifecycleState,
    /// Persistence durability.
    pub durability: Durability,
    /// Ownership relationship.
    pub ownership: Ownership,
    /// Visibility metadata derived from origin/durability/task tag.
    pub visibility: ThreadVisibility,
}

/// Bot creation specification including initial plugin registrations.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BotCreateSpec {
    /// Optional Bot name.
    pub name: Option<String>,
    /// Optional base priority (0 highest, 255 lowest).
    pub priority: Option<u8>,
    /// Ordered initial plugin registrations (empty uses composition defaults).
    pub plugins: Vec<agos_domain::BotPluginRegistration>,
}

impl BotCreateSpec {
    /// Construct an empty spec using defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the Bot name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Set the Bot priority.
    pub fn with_priority(mut self, priority: u8) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Set initial plugin registrations.
    pub fn with_plugins(mut self, plugins: Vec<agos_domain::BotPluginRegistration>) -> Self {
        self.plugins = plugins;
        self
    }
}

/// Assembled kernel facade.
pub struct Kernel {
    core: Arc<Core>,
}

impl Kernel {
    /// Phase-three assembly: register hooks, restore state, recover, and mark
    /// `recovery_done`. Failure is explicit and never partially started.
    pub fn assemble(
        ports: KernelPorts,
        hooks: impl KernelAssemblyInput,
    ) -> Result<Kernel, KernelError> {
        let core = ports.into_core();
        crate::restore::assemble_input(Arc::clone(&core), hooks)?;
        Ok(Kernel { core })
    }

    fn recovered_core(&self) -> Result<&Arc<Core>, KernelError> {
        self.core.ensure_recovered()?;
        Ok(&self.core)
    }

    /// Create a Bot with the default or explicit priority and publish `bot.created`.
    pub fn create_bot(
        &self,
        name: Option<String>,
        priority: Option<u8>,
    ) -> Result<BotId, KernelError> {
        let core = self.recovered_core()?;
        core.create_bot_internal(name, priority)
    }

    /// Create a Bot from a structured specification including initial plugins.
    pub fn create_bot_with_spec(&self, spec: BotCreateSpec) -> Result<BotId, KernelError> {
        let core = self.recovered_core()?;
        core.create_bot_spec_internal(spec)
    }

    /// Manifest of one compiled plugin factory registered in this kernel.
    pub fn plugin_manifest(
        &self,
        plugin_id: &agos_domain::PluginId,
    ) -> Option<agos_plugin::PluginManifest> {
        self.core.manifest_for_plugin(plugin_id)
    }

    /// Alias of [`Kernel::create_bot_with_spec`].
    pub fn create_bot_spec(&self, spec: BotCreateSpec) -> Result<BotId, KernelError> {
        self.create_bot_with_spec(spec)
    }

    /// Look up a Bot record.
    pub fn get_bot(&self, bot_id: &BotId) -> Result<BotRecord, KernelError> {
        let core = self.recovered_core()?;
        core.bot_record(bot_id).ok_or(KernelError::NotFound)
    }

    /// List all Bot records sorted by id.
    pub fn list_bots(&self) -> Result<Vec<BotRecord>, KernelError> {
        let core = self.recovered_core()?;
        Ok(core
            .bots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect())
    }

    /// List active plugin registrations for one Bot.
    pub fn bot_plugin_list(
        &self,
        bot_id: &BotId,
    ) -> Result<Vec<agos_domain::BotPluginRegistration>, KernelError> {
        let core = self.recovered_core()?;
        let bot = core.bot_record(bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
        }
        Ok(bot.plugins)
    }

    /// Alias of [`Kernel::bot_plugin_list`].
    pub fn list_bot_plugins(
        &self,
        bot_id: &BotId,
    ) -> Result<Vec<agos_domain::BotPluginRegistration>, KernelError> {
        self.bot_plugin_list(bot_id)
    }

    /// Dynamically register one compiled plugin on an Active Bot.
    pub fn bot_plugin_register(
        &self,
        bot_id: &BotId,
        registration: agos_domain::BotPluginRegistration,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        core.register_bot_plugin_internal(bot_id, registration)
    }

    /// Alias of [`Kernel::bot_plugin_register`].
    pub fn register_bot_plugin(
        &self,
        bot_id: &BotId,
        registration: agos_domain::BotPluginRegistration,
    ) -> Result<(), KernelError> {
        self.bot_plugin_register(bot_id, registration)
    }

    /// Dynamically unregister one plugin from an Active Bot.
    pub fn bot_plugin_unregister(
        &self,
        bot_id: &BotId,
        plugin_id: &agos_domain::PluginId,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        core.unregister_bot_plugin_internal(bot_id, plugin_id)
    }

    /// Alias of [`Kernel::bot_plugin_unregister`].
    pub fn unregister_bot_plugin(
        &self,
        bot_id: &BotId,
        plugin_id: &agos_domain::PluginId,
    ) -> Result<(), KernelError> {
        self.bot_plugin_unregister(bot_id, plugin_id)
    }

    /// Plugin diagnostics collected by the kernel (open degraded, hook isolation, ...).
    pub fn plugin_diagnostics(&self) -> Vec<agos_plugin::PluginDiagnostic> {
        self.core.plugin_diagnostics()
    }

    /// Diagnostic thread hook mask bits for one (Bot, thread, plugin).
    pub fn plugin_thread_hook_mask_bits(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        plugin_id: &PluginId,
    ) -> u32 {
        self.core
            .plugin_registrar_for_thread(bot_id, thread_id, plugin_id)
            .bits()
    }

    /// Diagnostic count of callers waiting on one Bot admin lock.
    #[doc(hidden)]
    pub fn bot_admin_waiters(&self, bot_id: &BotId) -> usize {
        self.core.bot_admin_waiters(bot_id)
    }

    /// Diagnostic count of live owned timer callbacks for one (Bot, plugin).
    pub fn plugin_owned_timer_count(&self, bot_id: &BotId, plugin_id: &PluginId) -> usize {
        self.core.plugin_owned_timer_count(bot_id, plugin_id)
    }

    /// Delete a Bot: gate rejects new work, publish `bot.deleted`, then cascade.
    ///
    /// Missing or already-deleted Bots are idempotent `Ok(())`.
    pub fn delete_bot(&self, bot_id: &BotId, reason: Option<String>) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        core.delete_bot_internal(bot_id, reason)
    }

    /// Create a durable root Thread owned by `bot_id`.
    pub fn create_thread(
        &self,
        bot_id: &BotId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<ThreadId, KernelError> {
        let core = self.recovered_core()?;
        core.create_root_thread(bot_id, title, priority)
    }

    /// Look up Thread metadata.
    pub fn get_thread(&self, thread_id: &ThreadId) -> Result<ThreadInfo, KernelError> {
        let core = self.recovered_core()?;
        let meta = core.thread_meta(thread_id).ok_or(KernelError::NotFound)?;
        let live = core.registry_get(thread_id);
        let title = match &live {
            Some(thread) => thread.title(),
            None => core
                .with_storage(|storage| storage.get_thread(thread_id))
                .ok()
                .flatten()
                .and_then(|record| record.title),
        };
        let ownership = if meta.parent.is_some() {
            Ownership::SourceSubthread
        } else {
            Ownership::BotRootDetached
        };
        let durability = meta.kind.durability();
        let tag = match &meta.kind {
            agos_bot::ThreadKind::Task { tag, .. } => tag.clone(),
            _ => live
                .as_ref()
                .and_then(|thread| thread.task_context().task_tag),
        };
        let origin = match &live {
            Some(thread) => thread.origin(),
            None => core
                .with_storage(|storage| storage.get_thread(thread_id))
                .ok()
                .flatten()
                .map(|record| record.origin)
                .unwrap_or_default(),
        };
        let visibility =
            if origin == ThreadOrigin::User && durability != Durability::Ephemeral && tag.is_none()
            {
                ThreadVisibility::Public
            } else {
                ThreadVisibility::Internal
            };
        Ok(ThreadInfo {
            bot_id: meta.bot_id,
            thread_id: meta.thread_id,
            title,
            parent_thread_id: meta.parent,
            priority: meta.priority,
            origin,
            lifecycle: meta.status,
            durability,
            ownership,
            visibility,
        })
    }

    /// Return the live thread handle (primarily for tests and diagnostics).
    pub fn thread_handle(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.core.registry_get(thread_id)
    }

    /// Route an inbox item to a thread lane synchronously.
    pub fn send(&self, thread_id: &ThreadId, item: InboxItem) -> Result<InboxItem, KernelError> {
        let core = self.recovered_core()?;
        let meta = core.thread_meta(thread_id).ok_or(KernelError::NotFound)?;
        let lock = core.bot_lifecycle_lock(&meta.bot_id);
        let (thread, reserved) = {
            let _guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let meta = core.thread_meta(thread_id).ok_or(KernelError::NotFound)?;
            if core.bot_deleted(&meta.bot_id) {
                return Err(KernelError::Conflict(format!(
                    "bot {} is deleted",
                    meta.bot_id
                )));
            }
            let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
            if thread.lifecycle_state() != LifecycleState::Active {
                return Err(KernelError::Conflict(format!(
                    "thread {thread_id} is not active"
                )));
            }
            let needs_admission = item.wake && thread.needs_new_turn_schedule();
            let reserved = if needs_admission {
                core.ensure_send_admission(thread_id)?
            } else {
                false
            };
            (thread, reserved)
        };
        // Activation runs inline on the lane and may invoke plugins that take
        // the Bot lifecycle lock (for example spawning an owned task), so the
        // lock is released before waiting for the lane reply. Delete-gate
        // validation above still serializes the admission decision.
        match thread.enqueue_inbox_sync(item) {
            Ok(stored) => Ok(stored),
            Err(error) => {
                if reserved {
                    core.release_send_admission(thread_id);
                }
                Err(map_inbox_error(error))
            }
        }
    }

    /// Interrupt a thread cooperatively and clean its scheduler entries.
    pub fn interrupt(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        if core.request_interrupt(thread_id, reason) {
            Ok(())
        } else {
            Err(KernelError::NotFound)
        }
    }

    /// Convert blocking foreground extension work of one thread to background.
    pub fn background(&self, thread_id: &ThreadId) -> Result<Vec<ToolCallId>, KernelError> {
        let core = self.recovered_core()?;
        let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
        if thread.pending_gate_id().is_some()
            || thread.execution_phase() == agos_thread::ExecutionPhase::GatePending
        {
            return Err(KernelError::Conflict(
                "thread has a pending gate".to_owned(),
            ));
        }
        let mut backgrounded = Vec::new();
        for runtime in core.extension_runtimes() {
            for call_id in runtime.background_thread(thread_id) {
                if !backgrounded.contains(&call_id) {
                    backgrounded.push(call_id);
                }
            }
        }
        for call_id in core.plugin_background_thread(thread_id) {
            if !backgrounded.contains(&call_id) {
                backgrounded.push(call_id);
            }
        }
        core.sync_extension_work_counts();
        Ok(backgrounded)
    }

    /// Query pending inbox items in delivery order.
    pub fn inbox(&self, thread_id: &ThreadId) -> Result<Vec<InboxItem>, KernelError> {
        let core = self.recovered_core()?;
        let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
        Ok(thread.pending_inbox())
    }

    /// Cancel one pending inbox item.
    pub fn cancel_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
        thread
            .cancel_inbox_sync(inbox_id.clone())
            .map_err(map_inbox_error)
    }

    /// Change delivery mode of one pending inbox item.
    pub fn set_inbox_delivery(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        delivery: Delivery,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
        thread
            .set_delivery_sync(inbox_id.clone(), delivery)
            .map_err(map_inbox_error)
    }

    /// Force a pending inbox item to `steer`.
    pub fn steer_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        self.set_inbox_delivery(thread_id, inbox_id, Delivery::Steer)
    }

    /// Force a pending inbox item to `queue`.
    pub fn queue_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        self.set_inbox_delivery(thread_id, inbox_id, Delivery::Queue)
    }

    /// Terminate a thread and its source-owned subtree through the close plan.
    pub fn terminate_thread(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        core.terminate_thread(thread_id, reason)
    }

    /// Delete a thread and its source-owned subtree through the close plan.
    pub fn delete_thread(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
    ) -> Result<(), KernelError> {
        let core = self.recovered_core()?;
        core.delete_thread(thread_id, reason)
    }

    /// Attach a subscriber to a live thread's event stream.
    pub fn subscribe_thread(
        &self,
        thread_id: &ThreadId,
        subscriber: Arc<dyn agos_domain::ThreadSubscriber>,
    ) -> Result<SubscriptionId, KernelError> {
        let core = self.recovered_core()?;
        let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
        let id = thread.subscribe(subscriber);
        core.track_subscription(thread_id, id.clone());
        Ok(id)
    }

    /// Remove a subscription; returns whether it existed.
    pub fn unsubscribe_thread(
        &self,
        thread_id: &ThreadId,
        subscription_id: &SubscriptionId,
    ) -> Result<bool, KernelError> {
        let core = self.recovered_core()?;
        let thread = core.registry_get(thread_id).ok_or(KernelError::NotFound)?;
        let removed = thread.unsubscribe(subscription_id);
        let _ = core.untrack_subscription(thread_id, subscription_id);
        Ok(removed)
    }

    /// Alias of [`Kernel::unsubscribe_thread`].
    pub fn unsubscribe(
        &self,
        thread_id: &ThreadId,
        subscription_id: &SubscriptionId,
    ) -> Result<bool, KernelError> {
        self.unsubscribe_thread(thread_id, subscription_id)
    }

    /// Fork a durable thread from `source` through the source lane round-trip.
    pub fn fork_thread(
        &self,
        source: ThreadId,
        options: ForkOptions,
    ) -> Result<ThreadId, KernelError> {
        let core = self.recovered_core()?;
        core.fork_thread_from_lane(source, options)
    }

    /// Current scheduler metrics snapshot.
    pub fn scheduler_metrics(&self) -> Result<SchedulerMetrics, KernelError> {
        self.core.ensure_accepting()?;
        self.core.scheduler_metrics()
    }

    /// Aggregate wait for all registered extension runtimes to become idle.
    pub fn wait_for_extension_idle(&self, timeout: Duration) -> IdleStatus {
        self.core.wait_for_extension_idle(timeout)
    }

    /// Tool owner diagnostics (duplicate tool names ignored with first owner kept).
    pub fn tool_diagnostics(&self) -> Vec<String> {
        self.core
            .tool_diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Query merged live+storage logical history for a bot-owned thread.
    pub fn thread_history(
        &self,
        bot: &BotId,
        thread_id: &ThreadId,
        query: HistoryQuery,
    ) -> Result<HistorySnapshot, KernelError> {
        self.core.ensure_accepting()?;
        HookHost::thread_history(&*self.core, bot, thread_id, query).map_err(KernelError::Host)
    }

    /// Query logical history for a thread, deriving its owning Bot from metadata.
    pub fn history(
        &self,
        thread_id: &ThreadId,
        query: HistoryQuery,
    ) -> Result<HistoryPage, KernelError> {
        self.core.ensure_accepting()?;
        let meta = self
            .core
            .thread_meta(thread_id)
            .ok_or(KernelError::NotFound)?;
        Ok(self.thread_history(&meta.bot_id, thread_id, query)?.page)
    }

    /// Drain the storage writer queue up to this barrier.
    pub fn flush_storage(&self) -> Result<(), KernelError> {
        self.core.flush_storage()
    }

    /// Storage row counts (diagnostics/tests).
    pub fn storage_counts(&self) -> Result<StorageCounts, KernelError> {
        self.core.with_storage(|storage| storage.counts())
    }

    /// Wake the timer service after advancing an injected manual clock.
    pub fn notify_clock_changed(&self) {
        self.core.notify_clock_changed();
    }

    /// Whether recovery assembly has completed.
    pub fn is_recovery_done(&self) -> bool {
        self.core
            .recovery_done
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Thread-facing host port for tests and composition helpers.
    pub fn thread_host(&self) -> Arc<dyn ThreadHost> {
        Arc::clone(&self.core) as Arc<dyn ThreadHost>
    }

    /// Extension-facing hook host port.
    pub fn hook_host(&self) -> Arc<dyn HookHost> {
        Arc::clone(&self.core) as Arc<dyn HookHost>
    }

    /// Bot-facing thread close host port.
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

    /// Injected identifier generator accessor.
    pub fn ids(&self) -> Arc<dyn IdGenerator> {
        Arc::clone(&self.core.ids)
    }

    /// Shutdown in fixed order: reject new work → cancel tokens → extensions →
    /// threads → drain writer → stop host/timer → join execution pool.
    pub fn shutdown(&self) -> Result<(), KernelError> {
        self.core.shutdown()
    }
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = self.core.shutdown();
    }
}

fn map_inbox_error(error: InboxError) -> KernelError {
    match error {
        InboxError::Conflict => KernelError::Conflict("inbox item conflict".to_owned()),
        InboxError::NotFound => KernelError::NotFound,
    }
}
