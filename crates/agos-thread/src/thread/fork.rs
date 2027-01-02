//! Fork construction, capture points, and init segment publication.
//!
//! Spec: docs/architecture/threads.md

use super::*;
use crate::projection::permission_state_matches;
use agos_domain::{
    BackgroundTaskJob, BackgroundTaskSnapshotPayload, ForkHintPayload, JobStatus, SpecialBlock,
    UnfinishedToolCall, UnfinishedToolCallsPayload,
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
        let thread_id = env.host.ids().next_thread_id();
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
        let mut fork_hook_state = HookStateSnapshot::new();
        fork_hook_state.inherit_thread_scope(&point.hook_state);
        for entry in fork_hook_state.thread_entries() {
            if let Ok(payload) = ThreadHookStateUpdatedPayload::new(
                entry.scope.clone(),
                entry.key.clone(),
                entry.value.clone(),
            ) {
                events.push(EventEnvelope::for_thread(
                    point.bot.clone(),
                    thread_id.clone(),
                    created_at,
                    EventPayload::ThreadHookStateUpdated(payload),
                ));
            }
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
        let owners = resolve_tool_sources(&env.hooks.tool_sources, &task_context);
        let visible_names: Vec<&str> = owners.keys().map(|name| name.as_str()).collect();
        let fork_history = LogicalHistory::from_head(point.head.clone());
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
            hook_state: fork_hook_state.clone(),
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
        let mut pending_state_entries: Vec<HookStateEntry> = Vec::new();
        // 4. ToolPermissions once when restricted and not already applied by
        // inherited Thread-scope hook state.
        if !permission_state_matches(&fork_hook_state, &opts.tool_policy, &visible_names)
            && let Some(entry) = permission_state_entry(&opts.tool_policy, &visible_names)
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
            pending_state_entries.push(entry);
        }
        // 5. ToolUnavailable/extension proposals at init, with hook state in
        // the same durable init batch.
        if !fork_history.is_empty() {
            let mut proposals = Vec::new();
            for hook in &env.hooks.context_hooks {
                proposals.extend(hook.special_proposals(&wake_ctx, SpecialBoundary::ForkInit));
            }
            let (accepted, state_updates) =
                special::filter_proposals(proposals, &fork_history, None, &[]);
            for proposal in accepted {
                let Some(payload) = proposal.payload else {
                    continue;
                };
                append_special(
                    payload,
                    proposal.source,
                    proposal.provenance,
                    "",
                    None,
                    false,
                )?;
            }
            pending_state_entries.extend(state_updates);
        }
        drop(append_special);
        for entry in pending_state_entries {
            if let Ok(state_payload) = ThreadHookStateUpdatedPayload::new(
                entry.scope.clone(),
                entry.key.clone(),
                entry.value.clone(),
            ) {
                fork_hook_state.insert_entry(entry);
                events.push(EventEnvelope::for_thread(
                    point.bot.clone(),
                    thread_id.clone(),
                    created_at,
                    EventPayload::ThreadHookStateUpdated(state_payload),
                ));
            }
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
            hook_state: fork_hook_state,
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

    /// Capture an immutable fork point from the current state.
    pub fn capture_fork_point(&self) -> ForkPoint {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
            hook_state: {
                let mut snapshot = HookStateSnapshot::new();
                snapshot.inherit_thread_scope(&state.hook_state);
                snapshot
            },
        }
    }

    /// Capture a fork point through the source lane.
    pub fn capture_fork_point_via_lane(self: &Arc<Self>) -> ForkPoint {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::CaptureReply { reply: tx });
        rx.recv().expect("lane dropped capture reply")
    }
}
