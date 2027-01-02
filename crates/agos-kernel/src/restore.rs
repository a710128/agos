//! Startup recovery assembly: history graph, restore, convergence, recover.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/kernel.md

use crate::core::Core;
use crate::error::KernelError;
use crate::ports::{KernelAssemblyInput, KernelHooks};
use agos_bot::CloseRequest;
use agos_bot::{
    BotDirectory, BotRecord, PersistedState, PersistedThreadState, ThreadKind,
    plan_restart_convergence,
};
use agos_domain::{BotId, ForkRestore, HistorySegment, SegmentId, ThreadId, ThreadRestoreInput};
use agos_scheduler::SchedulerCommand;
use agos_storage::{BotStatus as StoredBotStatus, HistoryGraph, NotificationState, ThreadStatus};
use agos_thread::{
    ContextHook, ExtError, ExtensionRuntime, LedgerSource, LifecycleObserver, OpaqueRow, Ownership,
    PreResponseGate, RestoreCtx, RestoredCheckpoint, RestoredJob, RestoredToolCall, RestoredTurn,
    Thread, ThreadConfig, ThreadError, ThreadRestoreData, ToolPolicy,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

struct KernelLedgerSource;

impl LedgerSource for KernelLedgerSource {
    fn load_rows(
        &self,
        _bot: &BotId,
        _thread: &ThreadId,
        _extension: &str,
    ) -> Result<Vec<OpaqueRow>, ExtError> {
        // S3 has no extension-owned ledger tables yet; later extensions add rows.
        Ok(Vec::new())
    }
}

fn map_stored_bot(record: agos_storage::BotRecord) -> BotRecord {
    let status = match record.status {
        StoredBotStatus::Active => agos_bot::BotStatus::Active,
        StoredBotStatus::Deleted => agos_bot::BotStatus::Deleted,
    };
    BotRecord {
        bot_id: record.bot_id,
        name: record.name,
        priority: record.priority,
        status,
        plugins: record.plugins,
    }
}

fn map_stored_status(status: ThreadStatus) -> agos_thread::LifecycleState {
    match status {
        ThreadStatus::Active => agos_thread::LifecycleState::Active,
        ThreadStatus::Terminated => agos_thread::LifecycleState::Terminated,
        ThreadStatus::Deleted => agos_thread::LifecycleState::Deleted,
    }
}

fn convert_graph(
    graph: HistoryGraph,
) -> Result<BTreeMap<SegmentId, Arc<HistorySegment>>, KernelError> {
    let mut segments: BTreeMap<SegmentId, Arc<HistorySegment>> = BTreeMap::new();
    for dto in graph.segments {
        if segments.contains_key(&dto.segment_id) {
            return Err(KernelError::History(format!(
                "duplicate segment {} in history graph",
                dto.segment_id
            )));
        }
        let parent = match &dto.parent_segment_id {
            Some(parent_id) => Some(segments.get(parent_id).cloned().ok_or_else(|| {
                KernelError::History(format!(
                    "segment {} references missing parent {}",
                    dto.segment_id, parent_id
                ))
            })?),
            None => None,
        };
        let segment = Arc::new(HistorySegment::new(
            dto.segment_id.clone(),
            dto.owner_thread_id,
            parent,
            dto.events,
            dto.messages,
        ));
        segments.insert(dto.segment_id, segment);
    }
    Ok(segments)
}

struct LoadedState {
    persisted: PersistedState,
    ordered_threads: Vec<agos_storage::ThreadRecord>,
    bots: BTreeMap<BotId, BotRecord>,
}

fn load_persisted_state(core: &Core) -> Result<LoadedState, KernelError> {
    let stored_bots = core.with_storage(|storage| storage.list_bots())?;
    let stored_threads = core.with_storage(|storage| storage.list_threads())?;
    let bots: BTreeMap<BotId, BotRecord> = stored_bots
        .into_iter()
        .map(|record| {
            let mapped = map_stored_bot(record);
            (mapped.bot_id.clone(), mapped)
        })
        .collect();
    // Parent-first topological order preserving storage creation order.
    let mut ordered = Vec::with_capacity(stored_threads.len());
    let mut seen: BTreeSet<ThreadId> = BTreeSet::new();
    let mut remaining = stored_threads;
    while !remaining.is_empty() {
        let mut progress = false;
        let mut deferred = Vec::new();
        for record in remaining {
            let ready = match &record.parent_thread_id {
                None => true,
                Some(parent) => seen.contains(parent),
            };
            if ready {
                seen.insert(record.thread_id.clone());
                ordered.push(record);
                progress = true;
            } else {
                deferred.push(record);
            }
        }
        if !progress {
            return Err(KernelError::History(
                "thread ownership topology has a cycle or missing parent".to_owned(),
            ));
        }
        remaining = deferred;
    }
    let persisted_threads: Vec<PersistedThreadState> = ordered
        .iter()
        .map(|record| {
            let kind = if record.parent_thread_id.is_some() {
                ThreadKind::Subthread
            } else {
                ThreadKind::Root
            };
            PersistedThreadState {
                bot_id: record.bot_id.clone(),
                thread_id: record.thread_id.clone(),
                parent: record.parent_thread_id.clone(),
                priority: record.priority,
                kind,
                status: map_stored_status(record.status),
            }
        })
        .collect();
    let persisted = PersistedState {
        bots: bots.values().cloned().collect(),
        threads: persisted_threads,
    };
    Ok(LoadedState {
        persisted,
        ordered_threads: ordered,
        bots,
    })
}

fn convert_snapshot(
    core: &Core,
    thread_id: &ThreadId,
    head: Option<Arc<HistorySegment>>,
    auto_resume: bool,
) -> Result<
    (
        ThreadRestoreData,
        Option<ForkRestore>,
        agos_domain::ThreadRestoreInput,
    ),
    KernelError,
> {
    let snapshot = core.with_storage(|storage| storage.thread_recovery_snapshot(thread_id))?;
    let restore_input = ThreadRestoreInput {
        bot_id: snapshot.bot_id.clone(),
        thread_id: snapshot.thread_id.clone(),
        head_segment_id: snapshot.head_segment_id.clone(),
        fork: snapshot.fork.clone(),
        core_state: snapshot.core_state.clone(),
        core_ledger: snapshot.core_ledger.clone(),
    };
    let mut tool_calls = Vec::new();
    for tool in &snapshot.tool_calls {
        if tool.status != agos_storage::ToolCallStatus::Started {
            continue;
        }
        let turn_id = tool.turn_id.clone().ok_or_else(|| {
            KernelError::History(format!(
                "started tool call {} has no turn metadata",
                tool.call_id
            ))
        })?;
        let reply_message_id = tool.reply_message_id.clone().ok_or_else(|| {
            KernelError::History(format!(
                "started tool call {} has no reply message",
                tool.call_id
            ))
        })?;
        let tool_name = tool.tool_name.clone().ok_or_else(|| {
            KernelError::History(format!(
                "started tool call {} has no tool name",
                tool.call_id
            ))
        })?;
        tool_calls.push(RestoredToolCall {
            call_id: tool.call_id.clone(),
            turn_id,
            reply_message_id,
            tool_name,
        });
    }
    let jobs = snapshot
        .jobs
        .iter()
        .map(|job| RestoredJob {
            job_id: job.job_id.clone(),
            call_id: job.call_id.clone(),
            turn_id: job.turn_id.clone(),
            reply_message_id: job.reply_message_id.clone(),
            tool_name: job.tool_name.clone(),
            job_type: job.job_type,
            status: job.status,
            background: job.background,
            notification_id: job.notification_id.clone(),
            notification_active: matches!(
                job.notification_state,
                NotificationState::Pending | NotificationState::Admitted
            ),
            output: job.output.clone(),
            child_thread_id: job.child_thread_id.clone(),
        })
        .collect();
    let turns = snapshot
        .turns
        .iter()
        .map(|turn| RestoredTurn {
            turn_id: turn.turn_id.clone(),
            trigger_message_id: turn.trigger_message_id.clone(),
            reply_message_id: turn.reply_message_id.clone(),
            requested: turn.requested,
            responded: turn.responded,
            failed: turn.failed,
            checkpointed: turn.checkpointed,
            history_only: turn.history_only,
        })
        .collect();
    let checkpoints: Vec<RestoredCheckpoint> = snapshot
        .checkpoints
        .iter()
        .map(|checkpoint| RestoredCheckpoint {
            turn_id: checkpoint.turn_id.clone(),
            reply_message_id: checkpoint.reply_message_id.clone(),
            consumed_message_ids: checkpoint.consumed_message_ids.clone(),
            history_only: checkpoint.history_only,
        })
        .collect();
    let terminal_error = snapshot
        .terminal_error
        .as_ref()
        .map(|error| error.error.clone());
    let terminal_error_target = snapshot
        .terminal_error
        .and_then(|error| error.target_message_id);
    let data = ThreadRestoreData {
        status: Some(map_stored_status(snapshot.status)),
        head,
        fork: snapshot.fork.clone(),
        pending_inbox: snapshot.pending_inbox,
        tool_calls,
        jobs,
        turns,
        checkpoints,
        resume_counts: snapshot.resume_counts,
        terminal_error,
        terminal_error_target,
        interrupted_suspended: snapshot.interrupted_suspended,
        steer_changed_inbox_ids: snapshot.steer_changed_inbox_ids,
        auto_resume,
        core_state: snapshot.core_state.clone(),
        core_ledger: snapshot.core_ledger,
    };
    Ok((data, snapshot.fork, restore_input))
}

fn push_active_runtime(
    active: &mut Vec<Arc<dyn ExtensionRuntime>>,
    runtime: Arc<dyn ExtensionRuntime>,
) {
    if !active
        .iter()
        .any(|existing| Arc::ptr_eq(existing, &runtime))
    {
        active.push(runtime);
    }
}

fn restore_threads(
    core: &Arc<Core>,
    loaded: &LoadedState,
    segments: &BTreeMap<SegmentId, Arc<HistorySegment>>,
    active_runtimes: &mut Vec<Arc<dyn ExtensionRuntime>>,
) -> Result<(), KernelError> {
    let ledger: Arc<dyn LedgerSource> = Arc::new(KernelLedgerSource);
    for record in &loaded.ordered_threads {
        let thread_id = record.thread_id.clone();
        let snapshot_head = core.with_storage(|storage| {
            storage
                .thread_restore_input(&thread_id)
                .map(|input| input.head_segment_id)
        })?;
        let head = match snapshot_head {
            Some(segment_id) => Some(segments.get(&segment_id).cloned().ok_or_else(|| {
                KernelError::History(format!(
                    "thread {thread_id} head segment {segment_id} is missing from history graph"
                ))
            })?),
            None => None,
        };
        let meta = core.thread_meta(&thread_id).ok_or_else(|| {
            KernelError::History(format!("thread {thread_id} missing from directory"))
        })?;
        let auto_resume = meta.kind == ThreadKind::Root
            && meta.parent.is_none()
            && meta.status == agos_thread::LifecycleState::Active;
        let (data, fork, _input) = convert_snapshot(core, &thread_id, head, auto_resume)?;
        let bot = loaded.bots.get(&record.bot_id).cloned().ok_or_else(|| {
            KernelError::History(format!(
                "thread {thread_id} references unknown bot {}",
                record.bot_id
            ))
        })?;
        let driver = Arc::clone(&core.main_driver) as Arc<dyn agos_model::ModelDriver>;
        let env = core.thread_env(driver);
        let host = Arc::clone(&env.host);
        let mut config = ThreadConfig::new(
            record.bot_id.clone(),
            thread_id.clone(),
            host,
            Arc::clone(&core.main_driver) as Arc<dyn agos_model::ModelDriver>,
        );
        config.title = record.title.clone();
        config.parent_thread_id = record.parent_thread_id.clone();
        config.base_priority = record.priority;
        config.bot_base_priority = bot.priority;
        config.origin = record.origin;
        config.durability = meta.kind.durability();
        config.ownership = if record.parent_thread_id.is_some() {
            Ownership::SourceSubthread
        } else {
            Ownership::BotRootDetached
        };
        config.tool_policy = ToolPolicy::All;
        config.task_tag = None;
        config.created_by_plugin = record.created_by_plugin.clone();
        config.max_model_retries = core.runtime_config.max_model_retries;
        config.env = env;
        let thread = Thread::restore(config, data).map_err(KernelError::Thread)?;
        core.registry_insert(Arc::clone(&thread));
        let _ = core.attach_storage_subscriber(&thread);
        if auto_resume {
            core.restored_roots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(thread_id.clone());
        }
        let ctx = RestoreCtx {
            bot_id: record.bot_id.clone(),
            thread_id: thread_id.clone(),
            head_segment_id: record.head_segment_id.clone(),
            fork,
            ledger: Some(Arc::clone(&ledger)),
        };
        for hook in core.lifecycle_hooks() {
            hook.on_restore(&ctx);
        }
        for runtime in core.extension_runtimes() {
            runtime.restore_thread(&ctx)?;
            push_active_runtime(active_runtimes, runtime);
        }
    }
    Ok(())
}

fn converge_and_recover(core: &Arc<Core>, loaded: &LoadedState) -> Result<(), KernelError> {
    // Restart convergence plans execute before recover and never enter recover.
    for plan in plan_restart_convergence(&loaded.persisted) {
        for entry in plan.entries {
            let request = CloseRequest::from_entry(&entry).with_reason("restart_convergence");
            core.close_durable_thread(&request);
        }
    }
    for record in &loaded.ordered_threads {
        let Some(thread) = core.registry_get(&record.thread_id) else {
            continue;
        };
        if thread.lifecycle_state() != agos_thread::LifecycleState::Active {
            continue;
        }
        thread.recover().map_err(KernelError::Thread)?;
    }
    Ok(())
}

pub(crate) fn assemble_input(
    core: Arc<Core>,
    input: impl KernelAssemblyInput,
) -> Result<(), KernelError> {
    let (hooks, registry) = input.into_assembly_parts();
    assemble_core(core, hooks, registry)
}

pub(crate) fn assemble_core(
    core: Arc<Core>,
    hooks: KernelHooks,
    registry: Option<agos_plugin::PluginRegistry>,
) -> Result<(), KernelError> {
    // 1. Validate/load the shared history graph once (fail-closed).
    let graph = core.with_storage(|storage| storage.load_history_graph())?;
    let segments = convert_graph(graph)?;

    // 2. Read persisted bots/threads topology and rebuild the authoritative directory.
    let loaded = load_persisted_state(&core)?;
    let directory = BotDirectory::from_records(&loaded.persisted)?;
    *core
        .directory
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = directory;
    *core
        .bots
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = loaded.bots.clone();

    // 3. Install hooks/plugin registry and start runtime host primitives.
    core.install_hooks(hooks);
    if let Some(registry) = registry {
        core.install_plugin_registry(registry)?;
    }
    if let Err(error) = core.start_runtime() {
        core.shutdown_components_on_failure();
        return Err(error);
    }
    let baseline_diagnostics: agos_storage::DiagnosticsSnapshot = {
        match core.with_storage(|storage| Ok(storage.diagnostics())) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                core.shutdown_components_on_failure();
                return Err(error);
            }
        }
    };

    let mut active_runtimes: Vec<Arc<dyn ExtensionRuntime>> = Vec::new();
    let result = (|| -> Result<(), KernelError> {
        // 4. Open plugin instances for every persisted Bot before thread restore.
        core.restore_bot_plugins(&loaded.bots)?;

        // 5. Restore every durable thread from own snapshot plus shared head Arc.
        restore_threads(&core, &loaded, &segments, &mut active_runtimes)?;

        // 6. Tombstone/Bot deletion convergence before recover.
        converge_and_recover(&core, &loaded)?;
        // Flush recovery/reconvergence writes before extensions read durable
        // history during startup reconciliation.
        core.flush_storage()?;

        // 7. Plugin post-restore startup reconciliation in factory order.
        core.startup_all_bot_plugins()?;

        // 8. Legacy extension startup for active bots in registration order.
        let active_bots: Vec<BotId> = loaded
            .persisted
            .bots
            .iter()
            .filter(|bot| !bot.is_deleted())
            .map(|bot| bot.bot_id.clone())
            .collect();
        for runtime in core.extension_runtimes() {
            runtime.startup(&active_bots)?;
            push_active_runtime(&mut active_runtimes, runtime);
        }

        // 7. Rebuild runnable set: register active threads with the scheduler.
        for record in &loaded.ordered_threads {
            let Some(thread) = core.registry_get(&record.thread_id) else {
                continue;
            };
            if thread.lifecycle_state() != agos_thread::LifecycleState::Active {
                continue;
            }
            let meta = core.thread_meta(&record.thread_id).ok_or_else(|| {
                KernelError::History(format!(
                    "thread {} missing from directory during runnable rebuild",
                    record.thread_id
                ))
            })?;
            let internal = matches!(meta.kind, ThreadKind::Task { tag: Some(_), .. });
            let ephemeral = meta.kind.is_ephemeral();
            core.scheduler_submit(SchedulerCommand::RegisterThread {
                thread_id: record.thread_id.clone(),
                parent: meta.parent.clone(),
                base_priority: record.priority,
                internal,
                ephemeral,
            })?;
        }

        // 8. Ensure recovery/convergence writes are persisted and propagate failures.
        core.flush_storage()?;
        if let Some(error) = core.take_enqueue_error() {
            return Err(KernelError::Storage(error));
        }
        let diagnostics = core.with_storage(|storage| Ok(storage.diagnostics()))?;
        if diagnostics.failed_batches > baseline_diagnostics.failed_batches
            || diagnostics.dropped_batches > baseline_diagnostics.dropped_batches
        {
            let message = diagnostics
                .last_error
                .map(|error| error.message)
                .unwrap_or_else(|| "recovery batch was not persisted".to_owned());
            return Err(KernelError::Storage(
                agos_storage::StorageError::InvalidEvent(format!(
                    "recovery persistence failed: {message}"
                )),
            ));
        }

        // 9. Kick recovered root work after scheduler registration.
        let roots: Vec<ThreadId> = core
            .restored_roots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect();
        for thread_id in roots {
            if let Some(thread) = core.registry_get(&thread_id)
                && thread.lifecycle_state() == agos_thread::LifecycleState::Active
            {
                thread.resume_recovered_work();
            }
        }
        Ok(())
    })();

    match result {
        Ok(()) => {
            core.recovery_done
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        Err(error) => {
            core.shutdown_all_bot_plugins(crate::plugins::ShutdownReason::ServiceShutdown);
            for runtime in active_runtimes.into_iter().rev() {
                let _ = runtime.shutdown();
            }
            core.shutdown_components_on_failure();
            // Close storage writer on failed assembly without drain semantics.
            let storage = {
                let mut guard = core
                    .storage
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.take()
            };
            if let Some(mut storage) = storage {
                let _ = storage.shutdown();
            }
            Err(error)
        }
    }
}

#[allow(dead_code)]
fn _unused(
    _: &dyn ContextHook,
    _: &dyn LifecycleObserver,
    _: &dyn PreResponseGate,
    _: ThreadError,
) {
}
