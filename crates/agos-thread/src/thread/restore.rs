//! Thread restore and recovery seams over own immutable history segments.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md

use super::*;
use agos_domain::{
    CoreHookExecution, CoreHookOwner, CoreHookScope, CoreHookStage, CoreThreadState,
    ExecutionInterruptedPayload, ForkRestore, InboxEnqueuedPayload, JobCompletedPayload,
    JobNotificationPayload, JobNotificationStatus, JobStatus, JobType, RestartNoticePayload,
    SpecialBlock, TerminalErrorRef, TurnResumedPayload,
};
use std::collections::BTreeMap;
use std::fmt;

/// Open tool call row restored from storage for recovery cancellation.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoredToolCall {
    /// Canonical call identifier.
    pub call_id: ToolCallId,
    /// Turn that started the call.
    pub turn_id: TurnId,
    /// Reply message carrying the call block.
    pub reply_message_id: MessageId,
    /// Tool name.
    pub tool_name: String,
}

/// Turn facts restored from storage for recovery cancellation/resume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredTurn {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Root trigger message identifier.
    pub trigger_message_id: MessageId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Whether `model.requested` was persisted.
    pub requested: bool,
    /// Whether `model.responded` was persisted.
    pub responded: bool,
    /// Whether `model.failed` was persisted.
    pub failed: bool,
    /// Whether `step.checkpointed` was persisted.
    pub checkpointed: bool,
    /// Whether this row is fork init history-only closure.
    pub history_only: bool,
}

/// Checkpoint facts restored from storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredCheckpoint {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Consumed inbox message identifiers.
    pub consumed_message_ids: Vec<MessageId>,
    /// Whether this checkpoint is fork init history-only closure.
    pub history_only: bool,
}

/// Job facts restored from storage for recovery.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoredJob {
    /// Job identifier (equals `call_id` in v0).
    pub job_id: ToolCallId,
    /// Originating tool call identifier.
    pub call_id: ToolCallId,
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Current job status.
    pub status: JobStatus,
    /// Whether the job was backgrounded.
    pub background: bool,
    /// Optional notification inbox item identifier.
    pub notification_id: Option<MessageId>,
    /// Whether the notification is pending/admitted and not yet terminal.
    pub notification_active: bool,
    /// Optional persisted Job output text for terminal notification recovery.
    pub output: Option<String>,
    /// Optional subagent child thread identifier.
    pub child_thread_id: Option<ThreadId>,
}

/// Own-state restore data supplied by the kernel/storage adapter.
#[derive(Debug, Clone, Default)]
pub struct ThreadRestoreData {
    /// Durable lifecycle state restored from storage.
    pub status: Option<LifecycleState>,
    /// Current own head segment Arc from the shared history graph.
    pub head: Option<Arc<HistorySegment>>,
    /// Fork restore metadata, when this thread was created by a fork.
    pub fork: Option<ForkRestore>,
    /// Pending inbox items in enqueue order.
    pub pending_inbox: Vec<InboxItem>,
    /// Open tool calls (non-history-only started rows).
    pub tool_calls: Vec<RestoredToolCall>,
    /// Background Job rows.
    pub jobs: Vec<RestoredJob>,
    /// Turn rows including history-only rows.
    pub turns: Vec<RestoredTurn>,
    /// Checkpoint rows including history-only rows.
    pub checkpoints: Vec<RestoredCheckpoint>,
    /// Resume attempt counts keyed by trigger message.
    pub resume_counts: BTreeMap<MessageId, u32>,
    /// Latest own terminal error reference.
    pub terminal_error: Option<TerminalErrorRef>,
    /// Next user message target for the latest own terminal error.
    pub terminal_error_target: Option<MessageId>,
    /// Whether the latest own control event is a user interrupt suspension.
    pub interrupted_suspended: bool,
    /// Pending own inbox ids changed to steer delivery.
    pub steer_changed_inbox_ids: Vec<MessageId>,
    /// Whether this thread is eligible for top-level automatic turn resume.
    pub auto_resume: bool,
    /// Core-owned structured thread state restored from storage.
    pub core_state: CoreThreadState,
    /// Core-owned hook execution ledger restored from storage.
    pub core_ledger: Vec<CoreHookExecution>,
}

/// Thread restore/recover error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadError {
    message: String,
}

impl ThreadError {
    /// Construct a restore/recover error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Human-readable message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ThreadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ThreadError {}

pub(crate) struct RecoveryInput {
    pub(crate) fork: Option<ForkRestore>,
    pub(crate) tools: Vec<RestoredToolCall>,
    pub(crate) jobs: Vec<RestoredJob>,
    pub(crate) turns: Vec<RestoredTurn>,
    pub(crate) checkpoints: Vec<RestoredCheckpoint>,
    pub(crate) resume_counts: BTreeMap<MessageId, u32>,
    pub(crate) interrupted_suspended: bool,
    pub(crate) steer_changed_inbox_ids: Vec<MessageId>,
    pub(crate) auto_resume: bool,
}

const MAX_TURN_RESUMES: u32 = 10;
const RESTART_NOTICE_TEXT: &str = "The server restarted while you were working. Continue from where you left off without repeating completed work.";

fn cancelled_error() -> TerminalErrorRef {
    TerminalErrorRef::non_retryable(Some("cancelled".to_owned()), "cancelled by recovery")
}

impl Thread {
    /// Restore a durable thread from own state plus a shared head segment Arc.
    ///
    /// The shared prefix is referenced through segment Arcs and never copied.
    pub fn restore(
        config: ThreadConfig,
        data: ThreadRestoreData,
    ) -> Result<Arc<Thread>, ThreadError> {
        let status = data.status.unwrap_or(LifecycleState::Active);
        if data.status.is_none() {
            return Err(ThreadError::new(
                "restore requires an explicit lifecycle status",
            ));
        }
        if data.status == Some(LifecycleState::Active) && data.head.is_none() {
            return Err(ThreadError::new(
                "active restored thread requires a head segment",
            ));
        }
        let restored_history = LogicalHistory::from_head(data.head.clone());
        data.core_state
            .validate()
            .map_err(|error| ThreadError::new(format!("invalid restored core state: {error}")))?;
        for (user_message, context_message) in &data.core_state.error_context_attached {
            for target in [user_message, context_message] {
                if *target == special::placeholder_id()
                    || !restored_history
                        .iter_messages()
                        .any(|message| &message.id == target)
                {
                    return Err(ThreadError::new(format!(
                        "restored core state target {target} is not in thread logical history"
                    )));
                }
            }
        }
        for trigger in data.core_state.restart_recovery.keys() {
            if *trigger == special::placeholder_id()
                || !restored_history
                    .iter_messages()
                    .any(|message| &message.id == trigger)
            {
                return Err(ThreadError::new(format!(
                    "restored core state recovery trigger {trigger} is not in thread logical history"
                )));
            }
        }
        let mut once_keys = std::collections::BTreeSet::new();
        for record in &data.core_ledger {
            record.validate().map_err(|error| {
                ThreadError::new(format!("invalid restored core ledger record: {error}"))
            })?;
            let key = (
                record.scope.clone(),
                record.owner.kind().to_owned(),
                record.owner.id().to_owned(),
                record.stage,
                record.occurrence,
            );
            if !once_keys.insert(key) {
                return Err(ThreadError::new("duplicate restored core ledger once key"));
            }
            let target = match &record.scope {
                CoreHookScope::Thread => None,
                CoreHookScope::RootTurn { trigger_message_id } => Some(trigger_message_id),
                CoreHookScope::Message { message_id } => Some(message_id),
            };
            if let Some(target) = target
                && (*target == special::placeholder_id()
                    || !restored_history
                        .iter_messages()
                        .any(|message| &message.id == target))
            {
                return Err(ThreadError::new(format!(
                    "restored core ledger target {target} is not in thread logical history"
                )));
            }
            for block_id in &record.block_ids {
                if !restored_history
                    .iter_messages()
                    .any(|message| &message.id == block_id)
                {
                    return Err(ThreadError::new(format!(
                        "restored core ledger block reference {block_id} is not in thread logical history"
                    )));
                }
            }
        }
        let mut inbox = InboxStore::default();
        for item in data.pending_inbox {
            if special::validate_inbox_special(&item).is_err() {
                return Err(ThreadError::new(
                    "restored pending inbox contains an invalid special block",
                ));
            }
            inbox.enqueue(item).map_err(|error| {
                ThreadError::new(format!("restored pending inbox conflict: {error}"))
            })?;
        }
        let mut history_only_turns = BTreeSet::new();
        for turn in &data.turns {
            if turn.history_only {
                history_only_turns.insert(turn.turn_id.clone());
            }
        }
        let now = config.env.host.now();
        let _ = now;
        let fork_source = data.fork.as_ref().map(|fork| fork.source_thread_id.clone());
        let fork_restore = data.fork.clone();
        let state = ThreadState {
            id: config.thread_id.clone(),
            bot_id: config.bot_id.clone(),
            title: config.title,
            parent_thread_id: config.parent_thread_id,
            base_priority: config.base_priority,
            bot_base_priority: config.bot_base_priority,
            origin: config.origin,
            durability: config.durability,
            ownership: config.ownership,
            tool_policy: config.tool_policy,
            task_tag: config.task_tag,
            budgets: config.budgets,
            max_model_retries: config.max_model_retries,
            created_by_plugin: config.created_by_plugin,
            fork_source,
            lifecycle: status,
            phase: ExecutionPhase::Idle,
            chain: HistoryChain::from_head(data.head),
            inbox,
            pending_gate: None,
            gate_fence: 0,
            active: None,
            active_tools: Vec::new(),
            active_jobs: Vec::new(),
            history_only_turns,
            terminal_error: None,
            pending_error_for_user: None,
            closed_notified: status != LifecycleState::Active,
            stop_fenced: false,
            attempt_counter: 0,
            core_state: data.core_state,
            inherited_ledger: data
                .core_ledger
                .iter()
                .filter(|record| record.inherits_on_fork())
                .cloned()
                .collect(),
            core_ledger: data.core_ledger,
            recovery: Some(RecoveryInput {
                fork: data.fork,
                tools: data.tool_calls,
                jobs: data.jobs,
                turns: data.turns,
                checkpoints: data.checkpoints,
                resume_counts: data.resume_counts,
                interrupted_suspended: data.interrupted_suspended,
                steer_changed_inbox_ids: data.steer_changed_inbox_ids,
                auto_resume: data.auto_resume,
            }),
        };
        let hooks = config.env.hooks;
        let thread = Arc::new(Self {
            id: config.thread_id,
            bot_id: config.bot_id,
            state: Mutex::new(state),
            lane: Mutex::new(LaneState {
                queue: VecDeque::new(),
                draining: false,
            }),
            subscriptions: SubscriptionRegistry::new(),
            hooks,
            host: config.env.host,
            hook_host: config.env.hook_host,
            driver: config.env.driver,
            initial_batch: Mutex::new(None),
            capture_waiters: std::sync::atomic::AtomicUsize::new(0),
            pending_preview: Mutex::new(None),
            pending_observation_ledger: Mutex::new(Vec::new()),
            pending_legacy_observers: Mutex::new(Vec::new()),
        });
        let info = thread.info_view();
        for hook in &thread.hooks.context_hooks {
            hook.on_legacy_thread_lifecycle(ThreadLifecycleEvent::Restoring, &info);
        }
        if let Some(runtime) = &thread.hooks.plugin_runtime {
            let now = thread.host.now();
            let source = fork_restore
                .as_ref()
                .map(|fork| fork.source_thread_id.clone())
                .and_then(|source| {
                    thread
                        .hook_host
                        .as_ref()
                        .and_then(|host| host.thread_info(&thread.bot_id, &source).ok())
                });
            runtime
                .on_thread_lifecycle(
                    ThreadLifecycleEvent::Restoring,
                    info,
                    source,
                    None,
                    fork_restore,
                )
                .map_err(|error| ThreadError::new(error.to_string()))?;
            let _ = now;
        }
        if let Some(error) = data.terminal_error {
            let mut state = thread
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.terminal_error = Some(error.clone());
            // Canonical ErrorContext blocks are the single durable truth. Only a
            // terminal error that has not yet been consumed by a user delivery
            // remains pending for the next user message.
            if data.terminal_error_target.is_none() {
                state.pending_error_for_user = Some(error);
            }
        }
        Ok(thread)
    }

    /// Fork restore metadata captured at restore time, if any.
    pub fn restore_fork(&self) -> Option<ForkRestore> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recovery
            .as_ref()
            .and_then(|recovery| recovery.fork.clone())
    }

    /// Recover an active thread from its own durable tail.
    ///
    /// Stale unfinished model requests, tool calls, and Jobs are cancelled
    /// at-most-once without rerunning. Top-level user root threads with an
    /// unfinished turn are resumed with a synthetic restart input bounded by
    /// ten attempts.
    pub fn recover(self: &Arc<Self>) -> Result<(), ThreadError> {
        let (
            recovery,
            lifecycle,
            own_events,
            own_messages,
            pending_ids,
            logical_history,
            task_context,
        ) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(recovery) = state.recovery.take() else {
                return Ok(());
            };
            let own = state.chain.own_history(&state.id);
            let events: Vec<EventEnvelope> = own.iter_events().cloned().collect();
            let messages: Vec<Message> = own.iter_messages().cloned().collect();
            let pending = state
                .inbox
                .pending_items()
                .into_iter()
                .map(|item| item.id.clone())
                .collect::<Vec<_>>();
            let lifecycle = state.lifecycle;
            let history = state.chain.logical_history();
            let context = state.task_context();
            (
                recovery, lifecycle, events, messages, pending, history, context,
            )
        };
        if lifecycle != LifecycleState::Active {
            return Ok(());
        }
        let now = self.host.now();
        let own_message_ids: BTreeSet<MessageId> =
            own_messages.iter().map(|m| m.id.clone()).collect();
        let mut cleanup_events: Vec<EventEnvelope> = Vec::new();
        let mut cleanup_messages: Vec<Message> = Vec::new();
        let mut inbox_additions: Vec<InboxItem> = Vec::new();
        let mut new_pending_ids = pending_ids.clone();
        let mut cleanup_terminal_error: Option<TerminalErrorRef> = None;

        // Cancel open tool calls at-most-once and append their error result messages.
        for tool in &recovery.tools {
            let error = cancelled_error();
            cleanup_events.push(self.event(
                now,
                EventPayload::ToolCallFailed(ToolCallFailedPayload {
                    call_id: tool.call_id.clone(),
                    error,
                }),
            ));
            let message_id = self.host.ids().next_message_id();
            let message = Message::new(
                message_id.clone(),
                self.id.clone(),
                MessageSource::Tool {
                    name: tool.tool_name.clone(),
                },
                vec![ContentBlock::tool_result(
                    tool.call_id.clone(),
                    "cancelled by recovery",
                    true,
                    Provenance::Tool {
                        name: tool.tool_name.clone(),
                    },
                )],
                false,
                tool.call_id.as_str().to_owned(),
                now,
            );
            cleanup_messages.push(message.clone());
            cleanup_events.push(self.event(now, EventPayload::MessageAppended(message)));
            let _ = (&tool.turn_id, &tool.reply_message_id, &message_id);
        }

        // Cancel running Jobs and compensate missing wake=false notifications.
        for job in recovery
            .jobs
            .iter()
            .filter(|job| job.status == JobStatus::Running)
        {
            let error = cancelled_error();
            cleanup_events.push(self.event(
                now,
                EventPayload::JobCompleted(JobCompletedPayload {
                    job_id: job.job_id.clone(),
                    status: JobStatus::Cancelled,
                    result: None,
                    output: None,
                    error: Some(error),
                    timeout: None,
                    notification_suppressed_by_wait: None,
                }),
            ));
            if job.background
                && job.notification_active
                && let Some(notification_id) = &job.notification_id
                && !new_pending_ids.contains(notification_id)
                && !own_message_ids.contains(notification_id)
            {
                let payload = JobNotificationPayload {
                    job_id: job.job_id.clone(),
                    call_id: job.call_id.clone(),
                    tool_name: job.tool_name.clone(),
                    status: JobNotificationStatus::Cancelled,
                    notice: "job_cancelled".to_owned(),
                    output: None,
                    error: Some("background job cancelled by recovery".to_owned()),
                    timeout: None,
                    truncated: None,
                    child_thread_id: job.child_thread_id.clone(),
                    description: None,
                    restart_cancel: Some(true),
                };
                let block = SpecialBlock::new(
                    SpecialPayload::JobNotification(payload).sanitize_markers(),
                    Provenance::System,
                )
                .map_err(|error| ThreadError::new(error.to_string()))?;
                let item = InboxItem::from_parts(
                    notification_id.clone(),
                    agos_domain::ItemType::Synthetic,
                    Delivery::Steer,
                    false,
                    MessageSource::System,
                    vec![ContentBlock::special(block)],
                    "",
                    Some(JsonValue::Object(
                        [(
                            "notice".to_owned(),
                            JsonValue::String("job_cancelled".to_owned()),
                        )]
                        .into_iter()
                        .collect(),
                    )),
                    now,
                );
                agos_domain::validate_special_inbox_item(&item)
                    .map_err(|error| ThreadError::new(error.to_string()))?;
                new_pending_ids.push(notification_id.clone());
                inbox_additions.push(item.clone());
                cleanup_events.push(self.event(
                    now,
                    EventPayload::InboxEnqueued(InboxEnqueuedPayload { item }),
                ));
            }
        }

        // Cancel unfinished model requests / checkpoint responded turns.
        let mut last_active_turn: Option<&RestoredTurn> = None;
        for turn in recovery.turns.iter().filter(|turn| !turn.history_only) {
            last_active_turn = Some(turn);
            if turn.requested && !turn.responded && !turn.failed {
                let error = cancelled_error();
                cleanup_terminal_error = Some(error.clone());
                cleanup_events.push(self.event(
                    now,
                    EventPayload::ModelFailed(ModelFailedPayload {
                        turn_id: turn.turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: turn.reply_message_id.clone(),
                        error,
                    }),
                ));
            } else if turn.responded && !turn.failed && !turn.checkpointed {
                let consumed = recovery
                    .checkpoints
                    .iter()
                    .find(|checkpoint| {
                        !checkpoint.history_only && checkpoint.turn_id == turn.turn_id
                    })
                    .map(|checkpoint| checkpoint.consumed_message_ids.clone())
                    .unwrap_or_default();
                cleanup_events.push(self.event(
                    now,
                    EventPayload::StepCheckpointed(StepCheckpointedPayload {
                        turn_id: turn.turn_id.clone(),
                        reply_message_id: turn.reply_message_id.clone(),
                        consumed_message_ids: consumed,
                    }),
                ));
            }
        }

        let reply_has_tool_call = |reply_id: &MessageId| -> bool {
            own_messages
                .iter()
                .chain(cleanup_messages.iter())
                .find(|message| &message.id == reply_id)
                .is_some_and(|message| {
                    message
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::ToolCall { .. }))
                })
        };
        let unfinished_turn = last_active_turn.filter(|turn| {
            if !turn.requested || turn.failed {
                false
            } else if !turn.checkpointed {
                true
            } else {
                reply_has_tool_call(&turn.reply_message_id)
            }
        });
        let open_work = unfinished_turn.is_some()
            || !recovery.tools.is_empty()
            || recovery
                .jobs
                .iter()
                .any(|job| job.status == JobStatus::Running);

        // Compute base trigger for resume counting.
        let restart_trigger_base = |trigger: &MessageId| -> MessageId {
            let is_restart_synthetic = own_messages.iter().any(|message| {
                &message.id == trigger
                    && message.item_type == Some(ItemType::Synthetic)
                    && special::is_special_kind(message, SpecialKind::RestartNotice)
            });
            if !is_restart_synthetic {
                return trigger.clone();
            }
            own_events
                .iter()
                .rev()
                .find_map(|event| match &event.payload {
                    EventPayload::TurnResumed(payload) => Some(payload.trigger_message_id.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| trigger.clone())
        };
        let resume_trigger = unfinished_turn.map(|turn| turn.trigger_message_id.clone());
        let base_trigger = resume_trigger.as_ref().map(restart_trigger_base);
        let resume_attempt = base_trigger.as_ref().map(|trigger| {
            recovery
                .resume_counts
                .get(trigger)
                .copied()
                .unwrap_or(0)
                .saturating_add(1)
        });

        let effective_root = base_trigger.clone();
        let mut recovery_scope_trigger: Option<MessageId> = None;
        let mut recovery_occurrence = 0u32;
        let mut accepted_plugins: Vec<special::AcceptedPluginHook> = Vec::new();
        let mut core_state_dirty = false;
        // Restart recovery boundary: plugin RestartRecovery hooks and legacy
        // read-only proposals against frozen pre-cleanup logical history.
        let fallback_candidates: Vec<&Message> = logical_history.iter_messages().collect();
        if let Some(fallback_trigger) = fallback_candidates
            .iter()
            .rev()
            .find(|message| message.item_type == Some(ItemType::User))
            .or_else(|| fallback_candidates.last())
            .map(|message| message.id.clone())
        {
            let wake_root_trigger = effective_root.clone().unwrap_or(fallback_trigger);
            let root_key = RootTurnKey {
                thread_id: self.id.clone(),
                trigger_message_id: wake_root_trigger.clone(),
            };
            let wake_ctx = WakeCtx {
                bot_id: self.bot_id.clone(),
                thread_id: self.id.clone(),
                root: root_key.clone(),
                trigger_message_id: wake_root_trigger.clone(),
                task_tag: task_context.task_tag.clone(),
                task_context: task_context.clone(),
                history: logical_history.clone(),
                delivered_message_ids: Vec::new(),
                core_state: {
                    let state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state.core_state.clone()
                },
            };
            let mut proposals = Vec::new();
            for hook in &self.hooks.context_hooks {
                proposals
                    .extend(hook.special_proposals(&wake_ctx, SpecialBoundary::RestartRecovery));
            }
            let (accepted, filter_diagnostics) = special::filter_proposals(
                proposals,
                &logical_history,
                effective_root.as_ref(),
                &[],
            );
            for diagnostic in filter_diagnostics {
                self.host.record_diagnostic(format!(
                    "plugin hook proposal rejected for thread {}: {diagnostic}",
                    self.id
                ));
            }
            for proposal in accepted {
                let message = special::proposal_message(
                    &self.id,
                    self.host.ids().next_message_id(),
                    &proposal,
                    now,
                )
                .map_err(|error| ThreadError::new(error.to_string()))?;
                cleanup_events
                    .push(self.event(now, EventPayload::MessageAppended(message.clone())));
                cleanup_messages.push(message);
            }
            let scope = CoreHookScope::RootTurn {
                trigger_message_id: wake_root_trigger.clone(),
            };
            let (occurrence, executed, info, history_snapshot) = {
                let state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let occurrence = state
                    .core_state
                    .restart_recovery
                    .get(&wake_root_trigger)
                    .copied()
                    .unwrap_or(0);
                let executed = self.executed_plugin_ids(
                    &state,
                    &scope,
                    CoreHookStage::RestartRecovery,
                    occurrence,
                );
                (
                    occurrence,
                    executed,
                    state.thread_info(),
                    state.chain.logical_history(),
                )
            };
            let _ = history_snapshot;
            recovery_occurrence = occurrence;
            let results = self.invoke_plugin_hooks_raw(
                ThreadHookStage::RestartRecovery,
                &logical_history,
                Some(&root_key),
                Some(&wake_root_trigger),
                &[],
                &task_context,
                occurrence,
                &executed,
                now,
            );
            let previous_batch = cleanup_messages.clone();
            let (accepted, diagnostics) = special::accept_plugin_results(
                results,
                ThreadHookStage::RestartRecovery,
                &self.id,
                now,
                self.host.ids(),
                &previous_batch,
            );
            for diagnostic in diagnostics {
                self.host.record_diagnostic(format!(
                    "plugin hook proposal rejected for thread {}: {diagnostic}",
                    self.id
                ));
            }
            let _ = info;
            if !accepted.is_empty() {
                recovery_scope_trigger = Some(wake_root_trigger);
                core_state_dirty = true;
            }
            accepted_plugins = accepted;
        }

        // Finalize recovery cleanup state (sealing/publishing is deferred so
        // TurnSettled observation hooks run before terminal events are visible
        // and share the same durable batch).
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for item in &inbox_additions {
                let _ = state.inbox.enqueue(item.clone());
            }
            if let Some(trigger) = &recovery_scope_trigger {
                state
                    .core_state
                    .restart_recovery
                    .insert(trigger.clone(), recovery_occurrence.saturating_add(1));
                let scope = CoreHookScope::RootTurn {
                    trigger_message_id: trigger.clone(),
                };
                let mut plugin_messages = Vec::new();
                for hook in &accepted_plugins {
                    plugin_messages.extend(hook.messages.iter().cloned());
                }
                for message in &plugin_messages {
                    if let [ContentBlock::Special(block)] = message.content.as_slice()
                        && let Some(patch) = special::core_tool_unavailable_patch(&block.payload)
                        && state.core_state.tool_unavailable.as_ref() != Some(&patch)
                    {
                        state.core_state.tool_unavailable = Some(patch);
                        core_state_dirty = true;
                    }
                }
                for message in &plugin_messages {
                    cleanup_events
                        .push(self.event(now, EventPayload::MessageAppended(message.clone())));
                    cleanup_messages.push(message.clone());
                }
                for hook in accepted_plugins {
                    let record = Self::build_core_ledger(
                        scope.clone(),
                        CoreHookOwner::Plugin {
                            plugin_id: hook.plugin_id,
                        },
                        CoreHookStage::RestartRecovery,
                        recovery_occurrence,
                        hook.outcome,
                        hook.block_ids,
                    )?;
                    self.push_core_ledger_record(&mut state, &mut cleanup_events, now, record);
                }
                if core_state_dirty {
                    self.push_core_state_event(&mut state, &mut cleanup_events, now)?;
                }
            } else if core_state_dirty {
                self.push_core_state_event(&mut state, &mut cleanup_events, now)?;
            }
            if let Some(error) = cleanup_terminal_error {
                state.terminal_error = Some(error.clone());
                state.pending_error_for_user = Some(error);
            }
            state.active_tools.clear();
            state.active_jobs.clear();
        }

        // Resume top-level root unfinished turns with bounded attempts.
        let should_resume = recovery.auto_resume
            && open_work
            && !recovery.interrupted_suspended
            && resume_trigger.is_some();
        let resume_attempt_value = resume_attempt.unwrap_or(1);
        let will_resume = should_resume && resume_attempt_value <= MAX_TURN_RESUMES;
        let resume_exhausted = should_resume && resume_attempt_value > MAX_TURN_RESUMES;

        // Recovery cancellation settles every affected root turn exactly once.
        // A successful auto-resume continuation keeps the root open; its terminal
        // settle is emitted when the resumed execution finishes.
        let mut settled_observation: Option<ObservationEvent> = None;
        if open_work
            && !will_resume
            && let Some(last) = last_active_turn
        {
            let root_trigger =
                special::effective_root_trigger(&logical_history, &last.trigger_message_id, false);
            let root_turns: Vec<&RestoredTurn> = recovery
                .turns
                .iter()
                .filter(|turn| !turn.history_only && turn.trigger_message_id == root_trigger)
                .collect();
            let turn_ids: Vec<TurnId> =
                root_turns.iter().map(|turn| turn.turn_id.clone()).collect();
            let reply_ids: BTreeSet<MessageId> = root_turns
                .iter()
                .map(|turn| turn.reply_message_id.clone())
                .collect();
            let mut call_ids: BTreeSet<ToolCallId> = recovery
                .tools
                .iter()
                .map(|tool| tool.call_id.clone())
                .collect();
            for job in &recovery.jobs {
                call_ids.insert(job.call_id.clone());
            }
            for message in own_messages.iter().chain(cleanup_messages.iter()) {
                if reply_ids.contains(&message.id) {
                    for block in &message.content {
                        if let ContentBlock::ToolCall { call_id, .. } = block {
                            call_ids.insert(call_id.clone());
                        }
                    }
                }
            }
            let mut message_ids = Vec::new();
            if !own_messages.iter().any(|m| m.id == root_trigger) {
                message_ids.push(root_trigger.clone());
            }
            for message in own_messages.iter().chain(cleanup_messages.iter()) {
                let is_tool_message = message.content.iter().any(|block| match block {
                    ContentBlock::ToolCall { call_id, .. }
                    | ContentBlock::ToolResult { call_id, .. } => call_ids.contains(call_id),
                    ContentBlock::Text { .. } | ContentBlock::Special(_) => false,
                });
                if (message.id == root_trigger
                    || reply_ids.contains(&message.id)
                    || is_tool_message)
                    && !message_ids.contains(&message.id)
                {
                    message_ids.push(message.id.clone());
                }
            }
            let final_reply_message_id = root_turns
                .iter()
                .rev()
                .find(|turn| turn.responded && !turn.failed)
                .map(|turn| turn.reply_message_id.clone());
            let (task_tag, origin) = {
                let state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (state.task_tag.clone(), state.origin)
            };
            let settled = TurnSettled {
                bot_id: self.bot_id.clone(),
                thread_id: self.id.clone(),
                root: RootTurnKey {
                    thread_id: self.id.clone(),
                    trigger_message_id: root_trigger.clone(),
                },
                turn_ids,
                trigger_message_id: root_trigger,
                final_reply_message_id,
                message_ids,
                tool_call_ids: call_ids.into_iter().collect(),
                outcome: if resume_exhausted {
                    TurnOutcome::Failed
                } else {
                    TurnOutcome::Cancelled
                },
                task_tag,
                origin,
            };
            settled_observation = Some(ObservationEvent::turn_settled(&settled));
        }

        if should_resume {
            let cleanup_batch =
                self.complete_with_observations(cleanup_events, cleanup_messages, Vec::new(), now);
            if let Some(batch) = cleanup_batch {
                self.publish(vec![batch]);
            }
            let trigger = resume_trigger.expect("resume trigger checked");
            let base = base_trigger.unwrap_or_else(|| trigger.clone());
            let attempt = resume_attempt_value;
            let mut events = Vec::new();
            let mut inbox_item: Option<InboxItem> = None;
            let mut exhausted_error: Option<TerminalErrorRef> = None;
            if resume_exhausted {
                events.push(self.event(
                    now,
                    EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                        reason: "resume_exhausted".to_owned(),
                    }),
                ));
                exhausted_error = Some(TerminalErrorRef::non_retryable(
                    Some("resume_exhausted".to_owned()),
                    "turn resume attempts exhausted",
                ));
            } else {
                events.push(self.event(
                    now,
                    EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                        reason: "recovery".to_owned(),
                    }),
                ));
                events.push(self.event(
                    now,
                    EventPayload::TurnResumed(TurnResumedPayload {
                        trigger_message_id: base,
                        attempt,
                    }),
                ));
                let item_id = self.host.ids().next_message_id();
                let metadata = JsonValue::Object(
                    [("notice".to_owned(), JsonValue::String("restart".to_owned()))]
                        .into_iter()
                        .collect(),
                );
                let block = SpecialBlock::new(
                    SpecialPayload::RestartNotice(RestartNoticePayload {
                        attempt,
                        message: RESTART_NOTICE_TEXT.to_owned(),
                    })
                    .sanitize_markers(),
                    Provenance::System,
                )
                .map_err(|error| ThreadError::new(error.to_string()))?;
                let item = InboxItem::from_parts(
                    item_id,
                    ItemType::Synthetic,
                    Delivery::Steer,
                    true,
                    MessageSource::System,
                    vec![ContentBlock::special(block)],
                    "",
                    Some(metadata),
                    now,
                );
                agos_domain::validate_special_inbox_item(&item)
                    .map_err(|error| ThreadError::new(error.to_string()))?;
                events.push(self.event(
                    now,
                    EventPayload::InboxEnqueued(InboxEnqueuedPayload { item: item.clone() }),
                ));
                inbox_item = Some(item);
            }
            {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(item) = inbox_item
                    && state.inbox.enqueue(item).is_ok()
                {
                    // inserted; the batch below publishes it.
                }
                if let Some(error) = &exhausted_error {
                    state.terminal_error = Some(error.clone());
                    state.pending_error_for_user = Some(error.clone());
                }
            }
            let observations: Vec<ObservationEvent> = if resume_exhausted {
                settled_observation.take().into_iter().collect()
            } else {
                Vec::new()
            };
            let resume_batch =
                self.complete_with_observations(events, Vec::new(), observations, now);
            if let Some(batch) = resume_batch {
                self.publish(vec![batch]);
            }
        } else {
            let observations: Vec<ObservationEvent> = settled_observation.into_iter().collect();
            let batch = self.complete_with_observations(
                cleanup_events,
                cleanup_messages,
                observations,
                now,
            );
            if let Some(batch) = batch {
                self.publish(vec![batch]);
            }
        }
        let _ = recovery.steer_changed_inbox_ids;
        Ok(())
    }

    /// Kick activation for recovered work after scheduler registration.
    pub fn resume_recovered_work(self: &Arc<Self>) {
        let awaiting_slot = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .active
                .as_ref()
                .is_some_and(|active| matches!(active.current, CurrentPhase::AwaitingSlot { .. }))
        };
        if awaiting_slot {
            self.host.request_wake(self.id.clone());
            return;
        }
        self.try_start_activation(true);
    }

    /// Cancel any in-flight model cancellation token without emitting events.
    pub fn cancel_active_token(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(active) = &state.active
            && let CurrentPhase::AwaitingSlot { cancel, .. }
            | CurrentPhase::ModelInFlight { cancel, .. } = &active.current
        {
            cancel.cancel();
            return true;
        }
        false
    }

    /// Whether automatic top-level recovery resume is enabled for this thread.
    pub fn auto_resume_enabled(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recovery
            .as_ref()
            .is_some_and(|recovery| recovery.auto_resume)
    }
}
