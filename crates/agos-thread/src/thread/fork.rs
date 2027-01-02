//! Fork construction, capture points, and init segment publication.
//!
//! Spec: docs/architecture/threads.md

use super::*;
use crate::projection::{permission_matches, permissions_state};
use agos_domain::{
    BackgroundTaskJob, BackgroundTaskSnapshotPayload, CoreHookExecution, CoreHookOutcome,
    CoreHookOwner, CoreHookScope, CoreHookStage, CoreThreadState, ForkHintPayload, JobStatus,
    SpecialBlock, ThreadCoreStateUpdatedPayload, UnfinishedToolCall, UnfinishedToolCallsPayload,
};

fn resolve_priority(point: &ForkPoint, options: &ForkOptions) -> u8 {
    let origin_base = match options.ownership {
        Ownership::SourceSubthread => point.source_base_priority,
        Ownership::BotRootDetached => point.bot_base_priority,
    };
    let resolved = match options.priority {
        PriorityPolicy::EqualSource => origin_base,
        PriorityPolicy::LowFloor(floor) => floor.max(origin_base),
        PriorityPolicy::Fixed(value) => value,
    };
    match options.ownership {
        Ownership::SourceSubthread => resolved.max(point.source_base_priority),
        Ownership::BotRootDetached => resolved,
    }
}

impl Thread {
    /// Construct a fork thread from a captured fork point in process-local state.
    pub fn from_fork(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
    ) -> Result<Arc<Thread>, ForkError> {
        Self::from_fork_titled(point, opts, env, None)
    }

    /// Construct a fork thread with an optional title.
    pub fn from_fork_titled(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
        title: Option<String>,
    ) -> Result<Arc<Thread>, ForkError> {
        Self::from_fork_titled_owned(point, opts, env, title, None)
    }

    /// Construct a fork thread with title and optional owning plugin id.
    pub fn from_fork_titled_owned(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
        title: Option<String>,
        created_by_plugin: Option<PluginId>,
    ) -> Result<Arc<Thread>, ForkError> {
        let thread_id = env.host.ids().next_thread_id();
        Self::from_fork_titled_owned_with_id(thread_id, point, opts, env, title, created_by_plugin)
    }

    /// Construct a fork thread using a caller-preallocated thread id.
    ///
    /// Used by the kernel so failed lifecycle/admission paths can clean up the
    /// known thread id (masks, subscriptions, plugin convergence).
    pub fn from_fork_titled_owned_with_id(
        thread_id: ThreadId,
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
        title: Option<String>,
        created_by_plugin: Option<PluginId>,
    ) -> Result<Arc<Thread>, ForkError> {
        let created_at = env.host.now();
        let max_model_retries = env.max_model_retries;
        let priority = resolve_priority(&point, &opts);
        let origin = opts.origin;
        let driver = opts
            .driver
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::clone(&env.driver));
        let parent_thread_id = match opts.ownership {
            Ownership::SourceSubthread => Some(point.source.clone()),
            Ownership::BotRootDetached => None,
        };
        let fork_history = LogicalHistory::from_head(point.head.clone());
        let inherited_ledger: Vec<CoreHookExecution> = point
            .core_ledger
            .iter()
            .filter(|record| record.inherits_on_fork())
            .cloned()
            .collect();
        let mut core_state: CoreThreadState = point.core_state.for_fork();
        let task_context = TaskContext {
            bot_id: point.bot.clone(),
            thread_id: thread_id.clone(),
            origin,
            base_priority: priority,
            durability: opts.durability,
            ownership: opts.ownership,
            tool_policy: opts.tool_policy.clone(),
            task_tag: opts.task_tag.clone(),
            budgets: opts.budgets.clone(),
        };
        let info = ThreadInfoView {
            bot_id: point.bot.clone(),
            thread_id: thread_id.clone(),
            title: title.clone(),
            parent: parent_thread_id.clone(),
            priority,
            origin,
            durability: opts.durability,
            ownership: opts.ownership,
            task_tag: opts.task_tag.clone(),
            visibility: if origin == ThreadOrigin::User
                && opts.durability == Durability::Durable
                && opts.task_tag.is_none()
            {
                ThreadVisibility::Public
            } else {
                ThreadVisibility::Internal
            },
            fork_source: Some(point.source.clone()),
            fork_restore: None,
            created_by_plugin: created_by_plugin.clone(),
            active: true,
            current_root_trigger: None,
            is_internal: !(origin == ThreadOrigin::User
                && opts.durability == Durability::Durable
                && opts.task_tag.is_none()),
            is_user_thread: origin == ThreadOrigin::User
                && opts.durability == Durability::Durable
                && opts.task_tag.is_none(),
        };
        for hook in &env.hooks.context_hooks {
            hook.on_legacy_thread_lifecycle(ThreadLifecycleEvent::Forking, &info);
        }
        if let Some(runtime) = &env.hooks.plugin_runtime {
            let source = env
                .hook_host
                .as_ref()
                .and_then(|host| host.thread_info(&point.bot, &point.source).ok());
            runtime
                .on_thread_lifecycle(
                    ThreadLifecycleEvent::Forking,
                    info.clone(),
                    source,
                    Some(ForkPointView::from_point(&point)),
                    None,
                )
                .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
        }
        let mut events = Vec::new();
        let mut messages = Vec::new();
        events.push(EventEnvelope::for_thread(
            point.bot.clone(),
            thread_id.clone(),
            created_at,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: title.clone(),
                parent_thread_id: parent_thread_id.clone(),
                priority,
                origin,
                created_by_plugin: created_by_plugin.clone(),
            }),
        ));
        events.push(EventEnvelope::for_thread(
            point.bot.clone(),
            thread_id.clone(),
            created_at,
            EventPayload::ThreadForked(ThreadForkedPayload {
                source_thread_id: point.source.clone(),
                prefix_head_segment_id: point.head.as_ref().map(|head| head.id.clone()),
                referenced_active_jobs: point.active_jobs.clone(),
            }),
        ));
        for record in &inherited_ledger {
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ThreadHookExecuted(record.clone()),
            ));
        }
        if !core_state.is_empty() {
            let payload = ThreadCoreStateUpdatedPayload::new(core_state.clone())
                .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ThreadCoreStateUpdated(payload),
            ));
        }
        for tool in &point.open_tools {
            let error = agos_domain::TerminalErrorRef::non_retryable(
                Some("cancelled".to_owned()),
                "cancelled by fork",
            );
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ToolCallFailed(ToolCallFailedPayload {
                    call_id: tool.call_id.clone(),
                    error: error.clone(),
                }),
            ));
            let message_id = env.host.ids().next_message_id();
            let message = Message::new(
                message_id,
                thread_id.clone(),
                MessageSource::Tool {
                    name: tool.tool_name.clone(),
                },
                vec![ContentBlock::tool_result(
                    tool.call_id.clone(),
                    "cancelled by fork",
                    true,
                    Provenance::Tool {
                        name: tool.tool_name.clone(),
                    },
                )],
                false,
                tool.call_id.as_str().to_owned(),
                created_at,
            );
            messages.push(message.clone());
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::MessageAppended(message),
            ));
        }
        let mut history_only_turns = BTreeSet::new();
        for turn in &point.open_turns {
            history_only_turns.insert(turn.turn_id.clone());
            match &turn.state {
                OpenTurnState::Requested => {
                    events.push(EventEnvelope::for_thread(
                        point.bot.clone(),
                        thread_id.clone(),
                        created_at,
                        EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn.turn_id.clone(),
                            trigger_message_id: turn.trigger_message_id.clone(),
                            reply_message_id: turn.reply_message_id.clone(),
                            error: agos_domain::TerminalErrorRef::non_retryable(
                                Some("cancelled".to_owned()),
                                "cancelled by fork",
                            ),
                        }),
                    ));
                }
                OpenTurnState::RespondedUncheckpointed {
                    consumed_message_ids,
                } => {
                    events.push(EventEnvelope::for_thread(
                        point.bot.clone(),
                        thread_id.clone(),
                        created_at,
                        EventPayload::StepCheckpointed(StepCheckpointedPayload {
                            turn_id: turn.turn_id.clone(),
                            reply_message_id: turn.reply_message_id.clone(),
                            consumed_message_ids: consumed_message_ids.clone(),
                        }),
                    ));
                }
            }
        }
        let mut tool_sources = env.hooks.tool_sources.clone();
        if let Some(runtime) = &env.hooks.plugin_runtime {
            tool_sources.extend(runtime.tool_sources(&point.bot));
        }
        let owners = resolve_tool_sources(&tool_sources, &task_context);
        let visible_names: Vec<&str> = owners.keys().map(|name| name.as_str()).collect();
        let placeholder_root = RootTurnKey {
            thread_id: thread_id.clone(),
            trigger_message_id: special::placeholder_id(),
        };
        let wake_ctx = WakeCtx {
            bot_id: point.bot.clone(),
            thread_id: thread_id.clone(),
            root: placeholder_root.clone(),
            trigger_message_id: placeholder_root.trigger_message_id.clone(),
            task_tag: opts.task_tag.clone(),
            task_context: task_context.clone(),
            history: fork_history.clone(),
            delivered_message_ids: Vec::new(),
            core_state: core_state.clone(),
        };
        let mut append_special = |payload: SpecialPayload,
                                  source: MessageSource,
                                  provenance: Provenance,
                                  dedup_key: &str,
                                  metadata: Option<JsonValue>,
                                  delivered: bool|
         -> Result<(), ForkError> {
            let block = SpecialBlock::new(payload.sanitize_markers(), provenance.clone())
                .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
            let message = Message::from_parts(
                env.host.ids().next_message_id(),
                thread_id.clone(),
                source,
                Some(ItemType::Synthetic),
                vec![ContentBlock::special(block)],
                false,
                dedup_key,
                metadata,
                created_at,
            );
            agos_domain::validate_special_message(&message)
                .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
            messages.push(message.clone());
            if delivered {
                events.push(EventEnvelope::for_thread(
                    point.bot.clone(),
                    thread_id.clone(),
                    created_at,
                    EventPayload::InboxDelivered(InboxDeliveredPayload {
                        inbox_id: message.id.clone(),
                        item_type: ItemType::Synthetic,
                        message,
                    }),
                ));
            } else {
                events.push(EventEnvelope::for_thread(
                    point.bot.clone(),
                    thread_id.clone(),
                    created_at,
                    EventPayload::MessageAppended(message),
                ));
            }
            Ok(())
        };
        // 1. ForkHint is always generated for every fork.
        append_special(
            SpecialPayload::ForkHint(ForkHintPayload {
                source_thread_id: point.source.clone(),
                title: opts
                    .hint
                    .as_ref()
                    .map(|hint| hint.title.clone())
                    .filter(|title| !title.is_empty()),
                message: agos_model::FORK_HINT_MESSAGE.to_owned(),
            }),
            MessageSource::System,
            Provenance::System,
            "fork_hint",
            Some(JsonValue::Object(
                [(
                    "notice".to_owned(),
                    JsonValue::String("fork_hint".to_owned()),
                )]
                .into_iter()
                .collect(),
            )),
            true,
        )?;
        // 2. BackgroundTaskSnapshot: active referenced Waitable jobs from the
        // current registry, missing/NonWaitable tools excluded, no output.
        let mut snapshot_jobs: Vec<BackgroundTaskJob> = Vec::new();
        for job in &point.active_jobs {
            if job.status != JobStatus::Running {
                continue;
            }
            let name = ToolName::new(job.tool_name.clone());
            let Some((_, spec)) = owners.get(&name) else {
                continue;
            };
            if spec.waitability != Waitability::Waitable {
                continue;
            }
            snapshot_jobs.push(BackgroundTaskJob {
                job_id: job.job_id.clone(),
                call_id: job.call_id.clone(),
                tool_name: job.tool_name.clone(),
                job_type: Some(job.job_type),
                status: job.status,
                child_thread_id: job.child_thread_id.clone(),
                description: None,
            });
        }
        if !snapshot_jobs.is_empty() {
            append_special(
                SpecialPayload::BackgroundTaskSnapshot(BackgroundTaskSnapshotPayload {
                    source_thread_id: point.source.clone(),
                    jobs: snapshot_jobs,
                }),
                MessageSource::System,
                Provenance::System,
                "",
                None,
                false,
            )?;
        }
        // 3. UnfinishedToolCalls summary (canonical cancellation ToolResults stay).
        if !point.open_tools.is_empty() {
            let mut calls: Vec<UnfinishedToolCall> = point
                .open_tools
                .iter()
                .map(|tool| UnfinishedToolCall {
                    call_id: tool.call_id.clone(),
                    tool_name: tool.tool_name.clone(),
                    reason: agos_model::UNFINISHED_TOOL_CALL_REASON.to_owned(),
                })
                .collect();
            calls.sort_by(|left, right| left.call_id.as_str().cmp(right.call_id.as_str()));
            append_special(
                SpecialPayload::UnfinishedToolCalls(UnfinishedToolCallsPayload { calls }),
                MessageSource::System,
                Provenance::System,
                "",
                None,
                false,
            )?;
        }
        let mut core_state_dirty = false;
        // 4. ToolPermissions once when restricted and not already applied by
        // inherited core state.
        if !permission_matches(&core_state, &opts.tool_policy, &visible_names)
            && let Some(permissions) = permissions_state(&opts.tool_policy, &visible_names)
            && let Some(payload) = tool_permissions_payload(&opts.tool_policy, &visible_names)
        {
            append_special(
                SpecialPayload::ToolPermissions(payload),
                MessageSource::System,
                Provenance::System,
                "",
                None,
                false,
            )?;
            core_state.permissions = Some(permissions);
            core_state_dirty = true;
        }
        // 5. Legacy read-only init proposals (transitional adapters/tests).
        if !fork_history.is_empty() {
            let mut proposals = Vec::new();
            for hook in &env.hooks.context_hooks {
                proposals.extend(hook.special_proposals(&wake_ctx, SpecialBoundary::ForkInit));
            }
            let (accepted, filter_diagnostics) =
                special::filter_proposals(proposals, &fork_history, None, &[]);
            for diagnostic in filter_diagnostics {
                env.host.record_diagnostic(format!(
                    "plugin hook proposal rejected for thread {thread_id}: {diagnostic}"
                ));
            }
            for proposal in accepted {
                append_special(
                    proposal.payload.clone(),
                    proposal.source,
                    proposal.provenance,
                    "",
                    None,
                    false,
                )?;
            }
        }
        drop(append_special);
        let core_fixed_block_ids: Vec<MessageId> =
            messages.iter().map(|message| message.id.clone()).collect();
        // 6. Plugin ForkInit hooks (registered via Forking lifecycle).
        let mut core_ledger: Vec<CoreHookExecution> = inherited_ledger.clone();
        let mut plugin_ledger_records: Vec<CoreHookExecution> = Vec::new();
        if let Some(runtime) = &env.hooks.plugin_runtime {
            let executed = BTreeSet::new();
            let call = ThreadHookCall {
                stage: ThreadHookStage::ForkInit,
                thread: &info,
                root: None,
                trigger_message_id: None,
                history: &fork_history,
                delivered_message_ids: &[],
                task_context: &task_context,
                occurrence: 0,
                executed_plugins: &executed,
                now: created_at,
                turn_settled: None,
                trigger_messages: &[],
            };
            let results = runtime.invoke_hook(ThreadHookStage::ForkInit, &call);
            let previous_batch = messages.clone();
            let (accepted, diagnostics) = special::accept_plugin_results(
                results,
                ThreadHookStage::ForkInit,
                &thread_id,
                created_at,
                env.host.ids(),
                &previous_batch,
            );
            for diagnostic in diagnostics {
                env.host.record_diagnostic(format!(
                    "plugin hook proposal rejected for thread {thread_id}: {diagnostic}"
                ));
            }
            for hook in accepted {
                for message in hook.messages {
                    messages.push(message.clone());
                    events.push(EventEnvelope::for_thread(
                        point.bot.clone(),
                        thread_id.clone(),
                        created_at,
                        EventPayload::MessageAppended(message),
                    ));
                }
                let record = CoreHookExecution::new(
                    CoreHookScope::Thread,
                    CoreHookOwner::Plugin {
                        plugin_id: hook.plugin_id,
                    },
                    CoreHookStage::ForkInit,
                    0,
                    hook.outcome,
                    hook.block_ids,
                )
                .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
                plugin_ledger_records.push(record);
            }
        }
        if !core_fixed_block_ids.is_empty() {
            let record = CoreHookExecution::new(
                CoreHookScope::Thread,
                CoreHookOwner::Core {
                    stage: CoreHookStage::ForkInit,
                },
                CoreHookStage::ForkInit,
                0,
                CoreHookOutcome::Appended,
                core_fixed_block_ids,
            )
            .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ThreadHookExecuted(record.clone()),
            ));
            core_ledger.push(record);
        }
        for record in plugin_ledger_records {
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ThreadHookExecuted(record.clone()),
            ));
            core_ledger.push(record);
        }
        if core_state_dirty {
            let payload = ThreadCoreStateUpdatedPayload::new(core_state.clone())
                .map_err(|error| ForkError::InvalidOptions(error.to_string()))?;
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ThreadCoreStateUpdated(payload),
            ));
        }
        let segment_id = env.host.ids().next_segment_id();
        let parent_segment = point.head.clone();
        let parent_id = parent_segment.as_ref().map(|head| head.id.clone());
        let initial_batch = ThreadEventBatch::new_durable(
            thread_id.clone(),
            SegmentMeta {
                segment_id: segment_id.clone(),
                parent_segment_id: parent_id,
            },
            events.clone(),
        )
        .expect("fork init batch is valid");
        let segment = match parent_segment {
            Some(parent) => HistorySegment::append_child(
                &parent,
                segment_id,
                thread_id.clone(),
                events,
                messages,
            ),
            None => Arc::new(HistorySegment::new(
                segment_id,
                thread_id.clone(),
                None,
                events,
                messages,
            )),
        };
        let state = ThreadState {
            id: thread_id.clone(),
            bot_id: point.bot.clone(),
            title,
            parent_thread_id,
            base_priority: priority,
            bot_base_priority: point.bot_base_priority,
            origin,
            durability: opts.durability,
            ownership: opts.ownership,
            tool_policy: opts.tool_policy,
            task_tag: opts.task_tag,
            budgets: opts.budgets,
            max_model_retries,
            created_by_plugin: created_by_plugin.clone(),
            fork_source: Some(point.source.clone()),
            lifecycle: LifecycleState::Active,
            phase: ExecutionPhase::Idle,
            chain: HistoryChain::from_head(Some(segment)),
            inbox: InboxStore::default(),
            pending_gate: None,
            gate_fence: 0,
            active: None,
            active_tools: Vec::new(),
            active_jobs: Vec::new(),
            history_only_turns,
            terminal_error: None,
            pending_error_for_user: None,
            closed_notified: false,
            stop_fenced: false,
            attempt_counter: 0,
            core_state,
            core_ledger,
            inherited_ledger,
            observation_fence: None,
            pending_observation_ledger: Vec::new(),
            recovery: None,
        };
        let hooks = env.hooks;
        Ok(Arc::new(Self {
            id: thread_id,
            bot_id: point.bot,
            state: Mutex::new(state),
            lane: Mutex::new(LaneState {
                queue: VecDeque::new(),
                draining: false,
            }),
            subscriptions: SubscriptionRegistry::new(),
            hooks,
            host: env.host,
            hook_host: env.hook_host,
            driver,
            initial_batch: Mutex::new(Some(initial_batch)),
            capture_waiters: std::sync::atomic::AtomicUsize::new(0),
            pending_legacy_observers: Mutex::new(Vec::new()),
        }))
    }

    /// Alias for [`Thread::from_fork`].
    pub fn init_from_fork(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
    ) -> Result<Arc<Thread>, ForkError> {
        Self::from_fork(point, opts, env)
    }

    /// Unified source forkability rule: no preview or sealed-unpublished
    /// observation fence, and an explicit point must match the committed head
    /// presence and point-identity to a committed chain segment.
    fn ensure_forkable_locked(
        state: &ThreadState,
        point: Option<&ForkPoint>,
    ) -> Result<(), HostError> {
        if let Some(fence) = &state.observation_fence {
            let message = match fence {
                super::observation::ObservationFence::Preview(_) => {
                    "cannot capture or fork while observation preview is unsealed"
                }
                super::observation::ObservationFence::SealedUnpublished(_) => {
                    "cannot capture or fork while observation batch is sealed but not yet published"
                }
            };
            return Err(HostError::Conflict(message.to_owned()));
        }
        let Some(point) = point else {
            return Ok(());
        };
        let committed_head = state.chain.head.as_ref();
        match (committed_head, point.head.as_ref()) {
            (None, None) => Ok(()),
            (Some(_), None) => Err(HostError::Conflict(
                "fork point head is missing while source has a committed head".to_owned(),
            )),
            (None, Some(_)) => Err(HostError::Conflict(
                "fork point head is present while source has no committed head".to_owned(),
            )),
            (Some(head), Some(point_head)) => {
                if std::sync::Arc::ptr_eq(head, point_head)
                    || Self::committed_chain_contains(state, point_head)
                {
                    Ok(())
                } else {
                    Err(HostError::Conflict(
                        "fork point head is not a committed source segment".to_owned(),
                    ))
                }
            }
        }
    }

    /// Current committed head match is O(1); older/stale points walk the
    /// committed parent chain as a bounded validation fallback.
    fn committed_chain_contains(state: &ThreadState, segment: &Arc<HistorySegment>) -> bool {
        let mut current = state.chain.head.as_ref();
        while let Some(candidate) = current {
            if std::sync::Arc::ptr_eq(candidate, segment) {
                return true;
            }
            current = candidate.parent.as_ref();
        }
        false
    }

    #[doc(hidden)]
    pub fn has_committed_segment(&self, segment: &Arc<HistorySegment>) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::committed_chain_contains(&state, segment)
    }

    /// Validate an explicit fork point against the source thread's unified
    /// forkability rule.
    #[doc(hidden)]
    pub fn validate_fork_point(&self, point: &ForkPoint) -> Result<(), HostError> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::ensure_forkable_locked(&state, Some(point))
    }

    /// Capture a fork point only when no observation preview is unsealed and
    /// no sealed observation batch is waiting for `publish`.
    pub fn try_capture_fork_point(&self) -> Result<ForkPoint, HostError> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::ensure_forkable_locked(&state, None)?;
        Ok(self.capture_fork_point_locked(&state))
    }

    /// Capture an immutable fork point from the committed state.
    ///
    /// Direct host actions use [`Self::try_capture_fork_point`] to reject
    /// preview/unpublished windows; lane capture runs after publish completes.
    pub fn capture_fork_point(&self) -> ForkPoint {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.capture_fork_point_locked(&state)
    }

    fn capture_fork_point_locked(&self, state: &ThreadState) -> ForkPoint {
        let mut open_tools = Vec::new();
        for record in &state.active_tools {
            open_tools.push(OpenToolSnapshot {
                call_id: record.call_id.clone(),
                turn_id: record.turn_id.clone(),
                reply_message_id: record.reply_message_id.clone(),
                provider_call_id: record.provider_call_id.clone(),
                tool_name: record.tool_name.clone(),
                input: record.input.clone(),
                idempotency_key: record.idempotency_key.clone(),
                attempt: record.attempt,
            });
        }
        let mut open_turns = Vec::new();
        if let Some(active) = &state.active {
            match &active.current {
                CurrentPhase::AwaitingSlot { turn, .. }
                | CurrentPhase::ModelInFlight { turn, .. }
                | CurrentPhase::RetryWait { turn, .. } => {
                    open_turns.push(OpenTurnSnapshot {
                        turn_id: turn.turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: turn.reply_message_id.clone(),
                        state: OpenTurnState::Requested,
                    });
                }
                CurrentPhase::ToolsRunning { turn, .. } => {
                    open_turns.push(OpenTurnSnapshot {
                        turn_id: turn.turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: turn.reply_message_id.clone(),
                        state: OpenTurnState::RespondedUncheckpointed {
                            consumed_message_ids: turn.consumed_message_ids.clone(),
                        },
                    });
                }
                CurrentPhase::BetweenSteps => {}
            }
        }
        ForkPoint {
            source: state.id.clone(),
            bot: state.bot_id.clone(),
            head: state.chain.head.clone(),
            open_tools,
            open_turns,
            active_jobs: state.active_jobs.clone(),
            source_base_priority: state.base_priority,
            bot_base_priority: state.bot_base_priority,
            core_ledger: state.inherited_ledger.clone(),
            core_state: state.core_state.for_fork(),
        }
    }

    /// Capture a fork point through the source lane.
    pub fn capture_fork_point_via_lane(self: &Arc<Self>) -> ForkPoint {
        let (tx, rx) = sync_channel(1);
        self.capture_waiters.fetch_add(1, Ordering::SeqCst);
        struct WaiterGuard<'a>(&'a AtomicUsize);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _guard = WaiterGuard(&self.capture_waiters);
        self.push_lane(LaneMessage::CaptureReply { reply: tx });
        rx.recv().expect("lane dropped capture reply")
    }

    /// Number of callers currently waiting for a lane fork-point capture.
    ///
    /// Deterministic synchronization hook for tests and diagnostics.
    #[doc(hidden)]
    pub fn capture_fork_waiters(&self) -> usize {
        self.capture_waiters.load(Ordering::SeqCst)
    }
}
