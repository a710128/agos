//! Port trait implementations (`ThreadHost`, `HookHost`) over `Core`.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md

use crate::core::Core;
use crate::error::KernelError;
use agos_domain::LogicalHistory;
use agos_domain::{
    BotId, GateId, HistoryPage, HistoryQuery, HistorySnapshot, IdGenerator, ThreadId, Timestamp,
    filter_history,
};
use agos_model::ModelDriver;
use agos_runtime_host::TimerToken;
use agos_scheduler::SchedulerCommand;
use agos_thread::{
    BoxedTask, DeadlineToken, GateOutcome, HistoryError, HookHost, HostError,
    SpawnError as ThreadSpawnError, ThreadCommand, ThreadHost, TimerGuard, TimerKey, WaitOutcome,
    WakeInput, current_lane_thread,
};
use std::sync::{Arc, Mutex};
use std::time::Instant;

impl Core {
    pub(crate) fn request_interrupt(&self, thread_id: &ThreadId, reason: Option<String>) -> bool {
        if self.registry_get(thread_id).is_none() {
            return false;
        }
        let mut targets = {
            let directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let subtree = directory.subtree(thread_id);
            if subtree.is_empty() {
                vec![thread_id.clone()]
            } else {
                subtree
            }
        };
        if targets.is_empty() {
            targets.push(thread_id.clone());
        }
        for target in targets {
            if self.registry_get(&target).is_none() {
                continue;
            }
            if let Some(thread) = self.registry_get(&target) {
                thread.fence_in_flight();
            }
            let cancel_reason = reason.as_deref().unwrap_or("interrupted");
            for runtime in self.extension_runtimes() {
                let _ = runtime.cancel_thread_work(&target, cancel_reason, false);
            }
            let _ = self.plugin_cancel_thread_work(&target, cancel_reason, false);
            self.scheduler_submit_lossy(SchedulerCommand::Interrupt {
                thread_id: target.clone(),
            });
            self.submit_lane(
                target,
                ThreadCommand::Interrupt {
                    reason: reason.clone(),
                },
            );
        }
        true
    }
}

impl Core {
    pub(crate) fn storage_thread_info(
        &self,
        id: &ThreadId,
    ) -> Result<Option<agos_thread::ThreadInfoView>, KernelError> {
        let Some(meta) = self.thread_meta(id) else {
            return Ok(None);
        };
        let record = self.with_storage(|storage| storage.get_thread(id))?;
        let Some(record) = record else {
            return Ok(None);
        };
        let fork_restore = self
            .with_storage(|storage| storage.thread_restore_input(id))?
            .fork;
        let (task_tag, durability) = match &meta.kind {
            agos_bot::ThreadKind::Task { tag, durability } => (tag.clone(), *durability),
            _ => (None, agos_thread::Durability::Durable),
        };
        let is_internal = !(record.origin == agos_domain::ThreadOrigin::User
            && durability == agos_thread::Durability::Durable
            && task_tag.is_none());
        let visibility = if is_internal {
            agos_thread::plugin_hooks::ThreadVisibility::Internal
        } else {
            agos_thread::plugin_hooks::ThreadVisibility::Public
        };
        Ok(Some(agos_thread::ThreadInfoView {
            bot_id: record.bot_id,
            thread_id: record.thread_id,
            title: record.title,
            parent: record.parent_thread_id.clone(),
            priority: record.priority,
            origin: record.origin,
            durability,
            ownership: if record.parent_thread_id.is_some() {
                agos_thread::Ownership::SourceSubthread
            } else {
                agos_thread::Ownership::BotRootDetached
            },
            task_tag,
            visibility,
            fork_source: fork_restore
                .as_ref()
                .map(|fork| fork.source_thread_id.clone()),
            fork_restore,
            created_by_plugin: record.created_by_plugin,
            active: record.status == agos_storage::ThreadStatus::Active,
            current_root_trigger: None,
            is_internal,
            is_user_thread: record.origin == agos_domain::ThreadOrigin::User && !is_internal,
        }))
    }
}

impl ThreadHost for Core {
    fn submit_lane(&self, thread: ThreadId, cmd: ThreadCommand) {
        Core::submit_lane(self, thread, cmd);
    }

    fn record_diagnostic(&self, message: String) {
        let mut diagnostics = self
            .tool_diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !diagnostics.iter().any(|existing| existing == &message) {
            diagnostics.push(message);
        }
    }

    fn spawn_blocking(&self, job: BoxedTask) {
        if let Some(runtime) = self.runtime.get() {
            runtime.pool.spawn(job);
        }
    }

    fn schedule_timer(&self, key: TimerKey, at: Instant) -> TimerGuard {
        let Some(runtime) = self.runtime.get() else {
            return TimerGuard::new(key);
        };
        let remaining = at.saturating_duration_since(Instant::now());
        let remaining_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
        let deadline_ms = self.clock.now_ms().saturating_add(remaining_ms);
        let timer = Arc::clone(&runtime.timer);
        let core_weak = Arc::downgrade(&self.arc());
        let target = current_lane_thread();
        let token_slot: Arc<Mutex<Option<TimerToken>>> = Arc::new(Mutex::new(None));
        let scheduled = timer.schedule_at(deadline_ms, move || {
            if let Some(core) = core_weak.upgrade()
                && let Some(target) = target
            {
                core.submit_lane(target, ThreadCommand::RetryDue);
            }
        });
        match scheduled {
            Ok(token) => {
                *token_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(token);
                let timer_for_cancel = Arc::clone(&runtime.timer);
                TimerGuard::with_cancel(key, move || {
                    if let Some(token) = token_slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take()
                    {
                        let _ = timer_for_cancel.cancel(&token);
                    }
                })
            }
            Err(_) => TimerGuard::new(key),
        }
    }

    fn request_wake(&self, thread: ThreadId) {
        self.wake_scheduler_for(&thread);
    }

    fn slot_released(&self, thread: ThreadId) {
        self.scheduler_submit_lossy(SchedulerCommand::SlotReleased { thread_id: thread });
    }

    fn begin_wait(
        &self,
        parent: ThreadId,
        child: ThreadId,
        call: agos_domain::ToolCallId,
    ) -> WaitOutcome {
        match self.scheduler_submit(SchedulerCommand::BeginWait {
            parent,
            child,
            call_id: call,
        }) {
            Ok(_) => WaitOutcome::Attached,
            Err(error) => WaitOutcome::Rejected {
                reason: error.to_string(),
            },
        }
    }

    fn end_wait(&self, parent: ThreadId, child: ThreadId, call: agos_domain::ToolCallId) {
        let _ = self.scheduler_submit(SchedulerCommand::EndWait {
            parent,
            child,
            call_id: call,
        });
    }

    fn schedule_retry(&self, thread: ThreadId, at: Instant) {
        let remaining = at.saturating_duration_since(Instant::now());
        let remaining_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
        let next_attempt_at_ms = self.clock.now_ms().saturating_add(remaining_ms);
        self.scheduler_submit_lossy(SchedulerCommand::ScheduleRetry {
            thread_id: thread,
            next_attempt_at_ms,
            error: "retryable".to_owned(),
        });
    }

    fn begin_tools(&self, thread: ThreadId) {
        self.scheduler_submit_lossy(SchedulerCommand::BeginTools { thread_id: thread });
    }

    fn end_tools(&self, thread: ThreadId) {
        self.scheduler_submit_lossy(SchedulerCommand::EndTools { thread_id: thread });
    }

    fn fork_from_point(
        &self,
        point: agos_thread::ForkPoint,
        opts: agos_thread::ForkOptions,
    ) -> Result<ThreadId, agos_thread::ForkError> {
        if agos_thread::in_lane_of(&point.source) {
            return Err(agos_thread::ForkError::Internal(
                "reentrant fork from source lane".to_owned(),
            ));
        }
        let core = self.arc();
        match core.create_fork_from_point(
            point,
            opts,
            None,
            Arc::clone(&core.main_driver) as Arc<dyn ModelDriver>,
            false,
            false,
            None,
        ) {
            Ok(thread_id) => Ok(thread_id),
            Err(KernelError::Fork(error)) => Err(error),
            Err(error) => Err(agos_thread::ForkError::Internal(error.to_string())),
        }
    }

    fn history(&self, q: HistoryQuery) -> Result<HistoryPage, HistoryError> {
        let Some(thread_id) = current_lane_thread() else {
            return Err(HistoryError::NotFound);
        };
        let Some(thread) = self.registry_get(&thread_id) else {
            return Err(HistoryError::NotFound);
        };
        let history = thread.logical_history_for_host();
        let mut page = filter_history(&history, &q);
        for message in &mut page.messages {
            if message.thread_id != thread_id {
                *message = message.with_thread_id(thread_id.clone());
            }
        }
        Ok(page)
    }

    fn ids(&self) -> &dyn IdGenerator {
        self.ids()
    }

    fn now(&self) -> Timestamp {
        Core::now(self)
    }
}

fn map_host_error(error: KernelError) -> HostError {
    match error {
        KernelError::Reentrant => HostError::Reentrant,
        KernelError::NotFound => HostError::NotFound,
        KernelError::Invalid(message) => HostError::Invalid(message),
        KernelError::Conflict(message) => HostError::Conflict(message),
        KernelError::Fork(agos_thread::ForkError::InvalidOptions(message)) => {
            HostError::Invalid(message)
        }
        KernelError::Fork(agos_thread::ForkError::SourceUnavailable) => HostError::NotFound,
        other => HostError::Internal(other.to_string()),
    }
}

impl HookHost for Core {
    fn spawn_task_thread(&self, spec: agos_thread::TaskSpec) -> Result<ThreadId, HostError> {
        self.arc()
            .spawn_task_thread_internal(spec)
            .map_err(map_host_error)
    }

    fn capture_fork_point(&self, id: &ThreadId) -> Result<agos_thread::ForkPoint, HostError> {
        let thread = self.registry_get(id).ok_or(HostError::NotFound)?;
        Ok(thread.capture_fork_point())
    }

    fn spawn_task_thread_at(
        &self,
        point: agos_thread::ForkPoint,
        spec: agos_thread::TaskSpec,
    ) -> Result<ThreadId, HostError> {
        self.arc()
            .spawn_task_thread_at_internal(point, spec)
            .map_err(map_host_error)
    }

    fn wake_thread(&self, id: &ThreadId, input: WakeInput) -> Result<(), HostError> {
        let Some(meta) = self.thread_meta(id) else {
            return Err(HostError::NotFound);
        };
        let lock = self.bot_lifecycle_lock(&meta.bot_id);
        let _guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(meta) = self.thread_meta(id) else {
            return Err(HostError::NotFound);
        };
        if self.bot_deleted(&meta.bot_id) {
            return Err(HostError::Conflict(format!(
                "bot {} is deleted",
                meta.bot_id
            )));
        }
        let Some(thread) = self.registry_get(id) else {
            return Err(HostError::NotFound);
        };
        if thread.lifecycle_state() != agos_thread::LifecycleState::Active {
            return Err(HostError::Conflict("thread is not active".to_owned()));
        }
        thread.submit_command(ThreadCommand::EnqueueInbox { item: input.item });
        Ok(())
    }

    fn interrupt_thread(&self, id: &ThreadId) -> Result<bool, HostError> {
        Ok(self.request_interrupt(id, None))
    }

    fn retire_thread(&self, id: &ThreadId) -> Result<(), HostError> {
        self.retire_thread_internal(id).map_err(map_host_error)
    }

    fn complete_turn_gate(
        &self,
        id: &ThreadId,
        g: &GateId,
        o: GateOutcome,
    ) -> Result<(), HostError> {
        let Some(thread) = self.registry_get(id) else {
            return Err(HostError::NotFound);
        };
        thread.submit_command(ThreadCommand::GateComplete {
            gate_id: g.clone(),
            outcome: o,
        });
        Ok(())
    }

    fn thread_info(
        &self,
        bot: &BotId,
        id: &ThreadId,
    ) -> Result<agos_thread::ThreadInfoView, HostError> {
        if let Some(thread) = self.registry_get(id) {
            if thread.bot_id() != bot {
                return Err(HostError::NotFound);
            }
            return Ok(thread.info_view());
        }
        let view = self
            .storage_thread_info(id)
            .map_err(|error| HostError::Internal(error.to_string()))?;
        match view {
            Some(view) if &view.bot_id == bot => Ok(view),
            _ => Err(HostError::NotFound),
        }
    }
    fn thread_history(
        &self,
        bot: &BotId,
        id: &ThreadId,
        q: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError> {
        if let Some(thread) = self.registry_get(id) {
            if thread.bot_id() != bot {
                return Err(HostError::NotFound);
            }
            let history = thread.logical_history();
            let mut page = filter_history(&history, &q);
            for message in &mut page.messages {
                if message.thread_id != *id {
                    *message = message.with_thread_id(id.clone());
                }
            }
            return Ok(HistorySnapshot {
                thread_id: id.clone(),
                page,
            });
        }
        let record = self
            .with_storage(|storage| storage.get_thread(id))
            .map_err(|error| HostError::Internal(error.to_string()))?;
        let Some(record) = record else {
            return Err(HostError::NotFound);
        };
        if &record.bot_id != bot {
            return Err(HostError::NotFound);
        }
        let page = self
            .with_storage(|storage| storage.thread_history_page(id, &q))
            .map_err(|error| HostError::Internal(error.to_string()))?;
        Ok(HistorySnapshot {
            thread_id: id.clone(),
            page,
        })
    }

    fn background_driver(&self) -> Arc<dyn ModelDriver> {
        Core::background_driver(self)
    }

    fn schedule_deadline(&self, t: DeadlineToken, at: Timestamp) -> Result<(), HostError> {
        let Some(runtime) = self.runtime.get() else {
            return Err(HostError::Internal(
                "runtime host is not started".to_owned(),
            ));
        };
        let target = match ThreadId::parse(t.as_str()) {
            Ok(thread_id) if self.registry_get(&thread_id).is_some() => thread_id,
            _ => current_lane_thread().ok_or_else(|| {
                HostError::Invalid(
                    "deadline token must name an existing thread or be scheduled from its lane"
                        .to_owned(),
                )
            })?,
        };
        if let Some((_, old_token)) = self
            .deadlines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&t)
        {
            let _ = runtime.timer.cancel(&old_token);
        }
        let timer = Arc::clone(&runtime.timer);
        let core_weak = Arc::downgrade(&self.arc());
        let token_for_cancel = t.clone();
        let callback_target = target.clone();
        let token = timer
            .schedule_at(at.as_unix_millis(), move || {
                if let Some(core) = core_weak.upgrade() {
                    core.deadlines
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&token_for_cancel);
                    let _ = core.request_interrupt(&callback_target, Some("deadline".to_owned()));
                }
            })
            .map_err(|error| HostError::Internal(error.to_string()))?;
        self.deadlines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(t, (target, token));
        Ok(())
    }

    fn cancel_deadline(&self, t: &DeadlineToken) -> Result<(), HostError> {
        let removed = self
            .deadlines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(t);
        if let Some((_, token)) = removed
            && let Some(runtime) = self.runtime.get()
        {
            let _ = runtime.timer.cancel(&token);
        }
        Ok(())
    }

    fn spawn_blocking(&self, f: BoxedTask) -> Result<(), ThreadSpawnError> {
        if self.shutting_down.load(std::sync::atomic::Ordering::SeqCst)
            || !self.accepting.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(ThreadSpawnError::ShuttingDown);
        }
        let Some(runtime) = self.runtime.get() else {
            return Err(ThreadSpawnError::ShuttingDown);
        };
        runtime.pool.try_spawn(f).map_err(|error| match error {
            agos_runtime_host::SpawnError::Closed => ThreadSpawnError::ShuttingDown,
            agos_runtime_host::SpawnError::QueueFull => {
                ThreadSpawnError::Rejected("execution pool queue full".to_owned())
            }
        })
    }

    fn now(&self) -> Timestamp {
        Core::now(self)
    }

    fn ids(&self) -> &dyn IdGenerator {
        Core::ids(self)
    }

    fn list_bot_threads(&self, bot: &BotId) -> Result<Vec<ThreadId>, HostError> {
        crate::history_query::list_bot_threads(self, bot)
    }

    fn full_history(&self, bot: &BotId, id: &ThreadId) -> Result<LogicalHistory, HostError> {
        crate::history_query::full_history(self, bot, id)
    }

    fn settled_turns(&self, bot: &BotId) -> Result<Vec<agos_domain::TurnSettled>, HostError> {
        crate::history_query::settled_turns(self, bot)
    }

    fn schedule_callback(
        &self,
        at: Timestamp,
        callback: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<TimerKey, HostError> {
        let Some(runtime) = self.runtime.get() else {
            return Err(HostError::Internal(
                "runtime host is not started".to_owned(),
            ));
        };
        let key = TimerKey::new(
            self.next_extension_timer
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst),
        );
        let timer = Arc::clone(&runtime.timer);
        let weak = Arc::downgrade(&self.arc());
        let callback_key = key;
        let mut guard = self
            .extension_timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let token = timer
            .schedule_at(at.as_unix_millis(), move || {
                if let Some(core) = weak.upgrade() {
                    core.extension_timers
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&callback_key);
                }
                callback();
            })
            .map_err(|error| HostError::Internal(error.to_string()))?;
        guard.insert(key, token);
        Ok(key)
    }

    fn cancel_callback(&self, key: TimerKey) -> bool {
        let removed = self
            .extension_timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&key);
        match removed {
            Some(token) => {
                if let Some(runtime) = self.runtime.get() {
                    runtime.timer.cancel(&token)
                } else {
                    false
                }
            }
            None => false,
        }
    }

    fn publish_core_event(
        &self,
        thread_id: &ThreadId,
        payload: agos_domain::EventPayload,
    ) -> Result<(), HostError> {
        let Some(meta) = self.thread_meta(thread_id) else {
            return Err(HostError::NotFound);
        };
        if self.bot_deleted(&meta.bot_id) {
            return Err(HostError::Conflict(format!(
                "bot {} is deleted",
                meta.bot_id
            )));
        }
        let Some(thread) = self.registry_get(thread_id) else {
            return Err(HostError::NotFound);
        };
        if thread.lifecycle_state() != agos_thread::LifecycleState::Active {
            return Err(HostError::Conflict(
                "thread is not active for core events".to_owned(),
            ));
        }
        thread.submit_command(ThreadCommand::CoreEvent { payload });
        Ok(())
    }
}
