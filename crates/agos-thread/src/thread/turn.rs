//! Model/tool turn loop, signals, retries, budgets, and streaming projection.
//!
//! Spec: docs/architecture/threads.md

use super::*;
use crate::projection::permission_matches;

impl Thread {
    fn build_snapshot(
        state: &ThreadState,
        hooks: &ThreadHooks,
        root: &RootTurnKey,
        delivered_ids: Vec<MessageId>,
        pre_captured_view: Option<Arc<dyn PluginRequestView>>,
    ) -> ProjectionSnapshot {
        let history = state.chain.logical_history();
        let request_view = pre_captured_view.or_else(|| {
            hooks
                .plugin_runtime
                .as_ref()
                .and_then(|runtime| runtime.request_view(&state.bot_id))
        });
        let mut plugin_system_sections = Vec::new();
        let mut tool_sources = hooks.tool_sources.clone();
        if let Some(view) = request_view {
            plugin_system_sections = view.system_sections(&history);
            tool_sources.extend(view.tool_sources());
        }
        ProjectionSnapshot {
            bot_id: state.bot_id.clone(),
            thread_id: state.id.clone(),
            root: root.clone(),
            trigger_message_id: root.trigger_message_id.clone(),
            task_tag: state.task_tag.clone(),
            task_context: state.task_context(),
            history,
            delivered_message_ids: delivered_ids,
            context_hooks: hooks.context_hooks.clone(),
            plugin_system_sections,
            tool_sources,
            core_state: state.core_state.clone(),
        }
    }

    /// Collect and append canonical special blocks required before the first
    /// model request of a root turn, plus core execution ledger/core state.
    fn prepare_first_request_specials(
        self: &Arc<Self>,
    ) -> Result<Option<Arc<dyn PluginRequestView>>, ThreadError> {
        let now = self.host.now();
        let preparation = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return Ok(None);
            }
            let Some(active) = state.active.as_ref() else {
                return Ok(None);
            };
            if !matches!(active.current, CurrentPhase::BetweenSteps) || active.model_calls != 0 {
                return Ok(None);
            }
            let deadline_exceeded = state.budgets.deadline_ms.is_some_and(|deadline| {
                now.as_unix_millis()
                    .saturating_sub(active.started_at.as_unix_millis())
                    >= deadline
            });
            let tool_budget_exceeded = state
                .budgets
                .max_tool_steps
                .is_some_and(|limit| active.tool_steps >= limit);
            let model_budget_exceeded = state
                .budgets
                .max_model_calls
                .is_some_and(|limit| active.model_calls >= limit);
            if deadline_exceeded || tool_budget_exceeded || model_budget_exceeded {
                return Ok(None);
            }
            (
                active.root.clone(),
                active.consumed_for_new_turn.clone(),
                state.chain.logical_history(),
                state.task_context(),
                state.tool_policy.clone(),
                state.core_state.clone(),
                state.core_ledger.clone(),
                self.hooks.context_hooks.clone(),
            )
        };
        let (
            root,
            delivered_ids,
            history,
            task_context,
            tool_policy,
            core_state,
            core_ledger,
            hooks,
        ) = preparation;
        let request_view = self
            .hooks
            .plugin_runtime
            .as_ref()
            .and_then(|runtime| runtime.request_view(&self.bot_id));
        let mut sources = self.hooks.tool_sources.clone();
        if let Some(view) = &request_view {
            sources.extend(view.tool_sources());
        }
        let mut messages = Vec::new();
        let mut permissions_patch: Option<CorePermissionsState> = None;
        let mut core_state_dirty = false;
        if !matches!(tool_policy, ToolPolicy::All) {
            let owners = resolve_tool_sources(&sources, &task_context);
            let names: Vec<&str> = owners.keys().map(|name| name.as_str()).collect();
            if !permission_matches(&core_state, &tool_policy, &names)
                && let Some(permissions) = permissions_state(&tool_policy, &names)
                && let Some(payload) = tool_permissions_payload(&tool_policy, &names)
                && let Ok(message) = special::build_special_message(
                    &self.id,
                    self.host.ids().next_message_id(),
                    MessageSource::System,
                    Provenance::System,
                    SpecialPayload::ToolPermissions(payload),
                    false,
                    "",
                    None,
                    now,
                )
            {
                permissions_patch = Some(permissions);
                core_state_dirty = true;
                messages.push(message);
            }
        }
        let effective_root =
            special::effective_root_trigger(&history, &root.trigger_message_id, false);
        let wake_root = RootTurnKey {
            thread_id: self.id.clone(),
            trigger_message_id: effective_root.clone(),
        };
        if !history.is_empty() {
            let wake_ctx = WakeCtx {
                bot_id: self.bot_id.clone(),
                thread_id: self.id.clone(),
                root: wake_root.clone(),
                trigger_message_id: effective_root.clone(),
                task_tag: task_context.task_tag.clone(),
                task_context: task_context.clone(),
                history: history.clone(),
                delivered_message_ids: delivered_ids.clone(),
                core_state: core_state.clone(),
            };
            let mut proposals = Vec::new();
            for hook in &hooks {
                proposals
                    .extend(hook.special_proposals(&wake_ctx, SpecialBoundary::FirstModelRequest));
            }
            let (accepted, filter_diagnostics) = special::filter_proposals(
                proposals,
                &history,
                Some(&effective_root),
                &delivered_ids,
            );
            for diagnostic in filter_diagnostics {
                self.host.record_diagnostic(format!(
                    "plugin hook proposal rejected for thread {}: {diagnostic}",
                    self.id
                ));
            }
            for proposal in accepted {
                if let Ok(message) = special::proposal_message(
                    &self.id,
                    self.host.ids().next_message_id(),
                    &proposal,
                    now,
                ) {
                    messages.push(message);
                }
            }
        }
        let scope = CoreHookScope::RootTurn {
            trigger_message_id: effective_root.clone(),
        };
        let executed: BTreeSet<String> = core_ledger
            .iter()
            .filter_map(|record| {
                if record.scope == scope
                    && record.stage == CoreHookStage::FirstModelRequest
                    && record.occurrence == 0
                    && let CoreHookOwner::Plugin { plugin_id } = &record.owner
                {
                    Some(plugin_id.clone())
                } else {
                    None
                }
            })
            .collect();
        let results = self.invoke_plugin_hooks_raw(
            ThreadHookStage::FirstModelRequest,
            &history,
            Some(&wake_root),
            Some(&effective_root),
            &delivered_ids,
            &task_context,
            0,
            &executed,
            now,
        );
        let previous_batch = messages.clone();
        let (accepted, diagnostics) = special::accept_plugin_results(
            results,
            ThreadHookStage::FirstModelRequest,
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
        let mut accepted = accepted;
        for hook in &mut accepted {
            for message in &hook.messages {
                if let [ContentBlock::Special(block)] = message.content.as_slice()
                    && let Some(state) = special::core_tool_unavailable_patch(&block.payload)
                    && core_state.tool_unavailable.as_ref() != Some(&state)
                {
                    core_state_dirty = true;
                }
            }
        }
        if messages.is_empty() && accepted.is_empty() && !core_state_dirty {
            return Ok(request_view);
        }
        let mut ledger_records = Vec::with_capacity(accepted.len());
        for hook in &accepted {
            let record = Self::build_core_ledger(
                scope.clone(),
                CoreHookOwner::Plugin {
                    plugin_id: hook.plugin_id.clone(),
                },
                CoreHookStage::FirstModelRequest,
                0,
                hook.outcome,
                hook.block_ids.clone(),
            )?;
            ledger_records.push(record);
        }
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return Ok(request_view);
            }
            let valid = state.active.as_ref().is_some_and(|active| {
                matches!(active.current, CurrentPhase::BetweenSteps)
                    && active.model_calls == 0
                    && active.root == root
            });
            if !valid {
                return Ok(request_view);
            }
            let mut next_core_state = state.core_state.clone();
            if let Some(permissions) = permissions_patch {
                next_core_state.permissions = Some(permissions);
            }
            let mut all_messages = messages;
            let mut plugin_messages = Vec::new();
            for hook in &accepted {
                plugin_messages.extend(hook.messages.iter().cloned());
            }
            for message in &plugin_messages {
                if let [ContentBlock::Special(block)] = message.content.as_slice()
                    && let Some(patch) = special::core_tool_unavailable_patch(&block.payload)
                    && next_core_state.tool_unavailable.as_ref() != Some(&patch)
                {
                    next_core_state.tool_unavailable = Some(patch);
                    core_state_dirty = true;
                }
            }
            let state_payload = if core_state_dirty {
                match ThreadCoreStateUpdatedPayload::new(next_core_state.clone()) {
                    Ok(payload) => Some(payload),
                    Err(error) => {
                        return Err(ThreadError::new(format!(
                            "invalid core state event: {error}"
                        )));
                    }
                }
            } else {
                None
            };
            state.core_state = next_core_state;
            all_messages.extend(plugin_messages);
            let mut events: Vec<EventEnvelope> = all_messages
                .iter()
                .map(|message| self.event(now, EventPayload::MessageAppended(message.clone())))
                .collect();
            for record in ledger_records {
                self.push_core_ledger_record(&mut state, &mut events, now, record);
            }
            if let Some(payload) = state_payload {
                events.push(self.event(now, EventPayload::ThreadCoreStateUpdated(payload)));
            }
            let batch = self.seal_durable(&mut state, events, all_messages.clone());
            if let Some(active) = state.active.as_mut() {
                active
                    .message_ids
                    .extend(all_messages.iter().map(|message| message.id.clone()));
            }
            batch
        };
        self.publish(vec![batch]);
        Ok(request_view)
    }

    fn fail_before_model(self: &Arc<Self>, error: ThreadError) {
        let prepared = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            let Some(active) = state.active.take() else {
                return;
            };
            if !matches!(active.current, CurrentPhase::BetweenSteps) || active.model_calls != 0 {
                state.active = Some(active);
                return;
            }
            let terminal = agos_domain::TerminalErrorRef::non_retryable(
                Some("core_ledger_invalid".to_owned()),
                error.to_string(),
            );
            state.terminal_error = Some(terminal.clone());
            state.pending_error_for_user = Some(terminal);
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                    reason: "core_ledger_invalid".to_owned(),
                }),
            );
            let settled = Self::settled_from_active(&state, active, TurnOutcome::Failed);
            (vec![event], settled)
        };
        let (events, settled) = prepared;
        self.cancel_root_deadline();
        let observations = vec![ObservationEvent::turn_settled(&settled)];
        if let Some(batch) =
            self.complete_with_observations(events, Vec::new(), observations, self.host.now())
        {
            self.publish(vec![batch]);
        }
        self.try_start_activation(true);
    }

    pub(super) fn begin_model_turn(self: &Arc<Self>) {
        let request_view = match self.prepare_first_request_specials() {
            Ok(view) => view,
            Err(error) => {
                self.fail_before_model(error);
                return;
            }
        };
        enum BeginOutcome {
            Settled {
                events: Vec<EventEnvelope>,
                volatile: Option<ThreadEventBatch>,
                settled: Box<TurnSettled>,
            },
            RequestSlot,
        }
        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            let Some(mut active) = state.active.take() else {
                return;
            };
            if !matches!(active.current, CurrentPhase::BetweenSteps) {
                state.active = Some(active);
                return;
            }
            let now = self.host.now();
            let deadline_exceeded = state.budgets.deadline_ms.is_some_and(|deadline| {
                now.as_unix_millis()
                    .saturating_sub(active.started_at.as_unix_millis())
                    >= deadline
            });
            let tool_budget_exceeded = state
                .budgets
                .max_tool_steps
                .is_some_and(|limit| active.tool_steps >= limit);
            let model_budget_exceeded = state
                .budgets
                .max_model_calls
                .is_some_and(|limit| active.model_calls >= limit);
            let budget_reason = if tool_budget_exceeded {
                Some("tool step budget exceeded")
            } else if model_budget_exceeded {
                Some("model call budget exceeded")
            } else if deadline_exceeded {
                Some("deadline budget exceeded")
            } else {
                None
            };
            if let Some(reason) = budget_reason {
                let turn_id = self.host.ids().next_turn_id();
                let reply_message_id = self.host.ids().next_message_id();
                active.turn_ids.push(turn_id.clone());
                let trigger_message_id = active.root.trigger_message_id.clone();
                let context_ids = state
                    .chain
                    .logical_history()
                    .iter_messages()
                    .map(|message| message.id.clone())
                    .collect::<Vec<_>>();
                let error = agos_domain::TerminalErrorRef::non_retryable(
                    Some("budget_exceeded".to_owned()),
                    reason,
                );
                let events = vec![
                    self.event(
                        now,
                        EventPayload::ModelRequested(ModelRequestedPayload {
                            turn_id: turn_id.clone(),
                            trigger_message_id: trigger_message_id.clone(),
                            reply_message_id: reply_message_id.clone(),
                            message_ids: context_ids,
                        }),
                    ),
                    self.event(
                        now,
                        EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn_id.clone(),
                            trigger_message_id,
                            reply_message_id,
                            error: error.clone(),
                        }),
                    ),
                ];
                let volatile = self.seal_volatile(vec![self.event(
                    now,
                    EventPayload::TurnFailed(TurnFailedPayload {
                        turn_id,
                        error: error.clone(),
                    }),
                )]);
                let settled = Self::settled_from_active(&state, active, TurnOutcome::Failed);
                state.phase = ExecutionPhase::Idle;
                state.active_tools.clear();
                state.active_jobs.clear();
                state.terminal_error = Some(error.clone());
                state.pending_error_for_user = Some(error);
                BeginOutcome::Settled {
                    events,
                    volatile,
                    settled: Box::new(settled),
                }
            } else {
                let turn_id = self.host.ids().next_turn_id();
                let reply_message_id = self.host.ids().next_message_id();
                let context_message_ids = state
                    .chain
                    .logical_history()
                    .iter_messages()
                    .map(|message| message.id.clone())
                    .collect::<Vec<_>>();
                let consumed_message_ids = active.consumed_for_new_turn.clone();
                active.consumed_for_new_turn.clear();
                active.turn_ids.push(turn_id.clone());
                active.model_calls = active.model_calls.saturating_add(1);
                let turn = TurnRuntime {
                    turn_id: turn_id.clone(),
                    trigger_message_id: active.root.trigger_message_id.clone(),
                    reply_message_id,
                    consumed_message_ids: consumed_message_ids.clone(),
                    context_message_ids,
                    drive_name: self.driver.driver_name().to_owned(),
                    model_name: self.driver.model_name().to_owned(),
                    text: String::new(),
                    started_emitted: false,
                    block_started: false,
                    tool_accums: BTreeMap::new(),
                    tool_calls: Vec::new(),
                    finish_reason: None,
                    requested_committed: false,
                    responded: false,
                    checkpointed: false,
                };
                state.attempt_counter = state.attempt_counter.wrapping_add(1);
                let attempt_serial = state.attempt_counter;
                let cancel = CancellationToken::new();
                let root = active.root.clone();
                let snapshot = Self::build_snapshot(
                    &state,
                    &self.hooks,
                    &root,
                    consumed_message_ids,
                    request_view,
                );
                active.request_tool_sources = snapshot.tool_sources.clone();
                active.current = CurrentPhase::AwaitingSlot {
                    turn,
                    attempt_serial,
                    cancel,
                    retries: 0,
                    snapshot: Box::new(snapshot),
                };
                state.active = Some(active);
                BeginOutcome::RequestSlot
            }
        };
        match outcome {
            BeginOutcome::Settled {
                events,
                volatile,
                settled,
            } => {
                self.cancel_root_deadline();
                let observations = vec![ObservationEvent::turn_settled(&settled)];
                let durable = self.complete_with_observations(
                    events,
                    Vec::new(),
                    observations,
                    self.host.now(),
                );
                let mut batches = Vec::new();
                if let Some(durable) = durable {
                    batches.push(durable);
                }
                if let Some(volatile) = volatile {
                    batches.push(volatile);
                }
                self.publish(batches);
                self.try_start_activation(true);
            }
            BeginOutcome::RequestSlot => {
                // Slot permission is required before any model work starts.
                self.host.request_wake(self.id.clone());
            }
        }
    }

    pub(super) fn handle_slot_granted(self: &Arc<Self>, serial: Option<u64>) {
        let grant = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let lifecycle = state.lifecycle;
            let Some(active) = state.active.as_mut() else {
                drop(state);
                return self.release_stale_slot();
            };
            let matches = matches!(
                &active.current,
                CurrentPhase::AwaitingSlot { attempt_serial, .. }
                    if serial == Some(*attempt_serial)
            );
            if !matches {
                drop(state);
                return self.release_stale_slot();
            }
            let replaced = std::mem::replace(&mut active.current, CurrentPhase::BetweenSteps);
            let CurrentPhase::AwaitingSlot {
                turn,
                attempt_serial,
                cancel,
                retries,
                snapshot,
            } = replaced
            else {
                unreachable!("validated awaiting-slot phase");
            };
            if lifecycle != LifecycleState::Active || cancel.is_cancelled() {
                active.current = CurrentPhase::BetweenSteps;
                drop(state);
                return self.release_stale_slot();
            }
            let turn_id = turn.turn_id.clone();
            active.current = CurrentPhase::ModelInFlight {
                turn,
                attempt_serial,
                cancel: cancel.clone(),
                retries,
            };
            Some((attempt_serial, turn_id, cancel, snapshot))
        };
        if let Some((attempt_serial, turn_id, cancel, snapshot)) = grant {
            self.spawn_model_worker(
                attempt_serial,
                turn_id,
                cancel,
                *snapshot,
                Arc::clone(&self.driver),
            );
        }
    }

    fn release_stale_slot(self: &Arc<Self>) {
        self.host.slot_released(self.id.clone());
    }

    fn spawn_model_worker(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        cancel: CancellationToken,
        snapshot: ProjectionSnapshot,
        driver: Arc<dyn ModelDriver>,
    ) {
        struct SlotReleaseGuard {
            host: Arc<dyn ThreadHost>,
            thread_id: ThreadId,
        }
        impl Drop for SlotReleaseGuard {
            fn drop(&mut self) {
                self.host.slot_released(self.thread_id.clone());
            }
        }
        let host = Arc::clone(&self.host);
        let thread = Arc::clone(self);
        let slot_guard = SlotReleaseGuard {
            host: Arc::clone(&host),
            thread_id: self.id.clone(),
        };
        host.spawn_blocking(Box::new(move || {
            use std::panic::{AssertUnwindSafe, catch_unwind};
            let mut slot_guard = Some(slot_guard);
            let result = catch_unwind(AssertUnwindSafe(|| {
                let wake_ctx = snapshot.wake_ctx();
                let mut system_sections = snapshot.plugin_system_sections.clone();
                for hook in &snapshot.context_hooks {
                    system_sections.extend(hook.system_sections(&wake_ctx));
                }
                let owners = resolve_tool_sources(&snapshot.tool_sources, &snapshot.task_context);
                let specs = tool_specs_list(&owners);
                let tools = tool_definitions(&specs);
                let input: ModelInput =
                    build_projection_input(&snapshot, system_sections, tools, ModelOptions::new())
                        .with_cancellation(cancel.clone());
                match driver.stream(input) {
                    Ok(mut stream) => loop {
                        if cancel.is_cancelled() {
                            return None;
                        }
                        match stream.next_event() {
                            Some(event) => {
                                if cancel.is_cancelled() {
                                    return None;
                                }
                                let terminal = event.is_terminal();
                                if terminal {
                                    return Some(Signal::ModelEvent {
                                        attempt_serial,
                                        turn_id: turn_id.clone(),
                                        event,
                                    });
                                }
                                thread.push_signal(Signal::ModelEvent {
                                    attempt_serial,
                                    turn_id: turn_id.clone(),
                                    event,
                                });
                            }
                            None => {
                                if cancel.is_cancelled() {
                                    return None;
                                }
                                return Some(Signal::ModelStreamError {
                                    attempt_serial,
                                    turn_id: turn_id.clone(),
                                    error: ModelError::driver(
                                        "model stream ended without a terminal event",
                                    ),
                                });
                            }
                        }
                    },
                    Err(error) => {
                        if cancel.is_cancelled() {
                            None
                        } else {
                            Some(Signal::ModelStreamError {
                                attempt_serial,
                                turn_id: turn_id.clone(),
                                error,
                            })
                        }
                    }
                }
            }));
            // The driver call has returned (or panicked): release the slot before
            // delivering the terminal signal to the lane.
            drop(slot_guard.take());
            match result {
                Ok(Some(signal)) => thread.push_signal(signal),
                Ok(None) => {}
                Err(_) => {
                    if !cancel.is_cancelled() {
                        thread.push_signal(Signal::ModelStreamError {
                            attempt_serial,
                            turn_id: turn_id.clone(),
                            error: ModelError::driver("model driver panicked"),
                        });
                    }
                }
            }
        }));
    }

    pub(super) fn handle_signal(self: &Arc<Self>, signal: Signal) {
        match signal {
            Signal::ModelEvent {
                attempt_serial,
                turn_id,
                event,
            } => self.handle_model_event(attempt_serial, turn_id, event),
            Signal::ModelStreamError {
                attempt_serial,
                turn_id,
                error,
            } => self.handle_model_error(attempt_serial, turn_id, error),
            Signal::ToolResult {
                call_id,
                turn_id,
                result,
                duration_ms,
            } => {
                let fenced = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .stop_fenced;
                if !fenced {
                    self.handle_tool_result(call_id, turn_id, result, duration_ms);
                }
            }
        }
    }

    fn handle_model_event(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        event: ModelEvent,
    ) {
        match event {
            ModelEvent::TextDelta { delta } => {
                let (batch, update) = {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let Some(active) = state.active.as_mut() else {
                        return;
                    };
                    let CurrentPhase::ModelInFlight {
                        turn,
                        attempt_serial: current_serial,
                        ..
                    } = &mut active.current
                    else {
                        return;
                    };
                    if *current_serial != attempt_serial || turn.turn_id != turn_id {
                        return;
                    }
                    let now = self.host.now();
                    let mut events = Vec::new();
                    let reply_id = turn.reply_message_id.clone();
                    if !turn.started_emitted {
                        turn.started_emitted = true;
                        events.push(self.event(
                            now,
                            EventPayload::TurnStarted(TurnStartedPayload {
                                turn_id: turn_id.clone(),
                                trigger_message_id: turn.trigger_message_id.clone(),
                                reply_message_id: reply_id.clone(),
                            }),
                        ));
                    }
                    if !turn.block_started {
                        turn.block_started = true;
                        events.push(self.event(
                            now,
                            EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
                                turn_id: turn_id.clone(),
                                reply_message_id: reply_id.clone(),
                                block_index: 0,
                                block_type: "text".to_owned(),
                            }),
                        ));
                    }
                    turn.text.push_str(&delta);
                    events.push(self.event(
                        now,
                        EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                            turn_id: turn_id.clone(),
                            reply_message_id: reply_id,
                            block_index: 0,
                            delta,
                        }),
                    ));
                    let batch = self.seal_volatile(events);
                    (batch, true)
                };
                let _ = update;
                if let Some(batch) = batch {
                    self.publish(vec![batch]);
                }
            }
            ModelEvent::ReasoningDelta { .. } => {}
            ModelEvent::ToolCallDelta(delta) => {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(active) = state.active.as_mut() else {
                    return;
                };
                let CurrentPhase::ModelInFlight {
                    turn,
                    attempt_serial: current_serial,
                    ..
                } = &mut active.current
                else {
                    return;
                };
                if *current_serial != attempt_serial || turn.turn_id != turn_id {
                    return;
                }
                let entry = turn.tool_accums.entry(delta.index).or_default();
                if let Some(call_id) = delta.call_id {
                    entry.provider_call_id = Some(call_id);
                }
                if let Some(name) = delta.name {
                    entry.name = Some(name);
                }
                entry.arguments.push_str(&delta.arguments_delta);
            }
            ModelEvent::Completed {
                finish_reason,
                usage: _,
            } => {
                self.handle_model_completed(attempt_serial, turn_id, finish_reason);
            }
            ModelEvent::Error(error) => {
                self.handle_model_error(attempt_serial, turn_id, error);
            }
        }
    }

    fn handle_model_completed(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        finish_reason: ModelFinishReason,
    ) {
        enum CompletedOutcome {
            Settled {
                events: Vec<EventEnvelope>,
                messages: Vec<Message>,
                volatile: Option<ThreadEventBatch>,
                settled: Box<TurnSettled>,
            },
            StartTools {
                batches: Vec<ThreadEventBatch>,
            },
        }
        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(mut active) = state.active.take() else {
                return;
            };
            let valid = matches!(
                &active.current,
                CurrentPhase::ModelInFlight {
                    turn,
                    attempt_serial: current_serial,
                    ..
                } if *current_serial == attempt_serial && turn.turn_id == turn_id
            );
            if !valid {
                state.active = Some(active);
                return;
            }
            let CurrentPhase::ModelInFlight { mut turn, .. } =
                std::mem::replace(&mut active.current, CurrentPhase::BetweenSteps)
            else {
                state.active = Some(active);
                return;
            };
            let now = self.host.now();
            let mut blocks = Vec::new();
            if !turn.text.is_empty() {
                blocks.push(ContentBlock::text(
                    turn.text.clone(),
                    Provenance::Model {
                        driver: turn.drive_name.clone(),
                        model: turn.model_name.clone(),
                    },
                ));
            }
            let accums = std::mem::take(&mut turn.tool_accums);
            let mut tool_calls = Vec::new();
            for (_, accum) in accums {
                let Some(name) = accum.name.clone() else {
                    continue;
                };
                let call_id = self.host.ids().next_tool_call_id();
                let input = parse_tool_input(&accum.arguments);
                let model_provenance = Provenance::Model {
                    driver: turn.drive_name.clone(),
                    model: turn.model_name.clone(),
                };
                blocks.push(ContentBlock::tool_call(
                    call_id.clone(),
                    name.clone(),
                    input.clone(),
                    model_provenance,
                ));
                tool_calls.push(TurnToolCall {
                    idempotency_key: call_id.as_str().to_owned(),
                    call_id,
                    provider_call_id: accum.provider_call_id,
                    name,
                    input,
                    attempt: 1,
                });
            }
            let reply_message_id = turn.reply_message_id.clone();
            let response_finish = map_finish_reason(finish_reason);
            let reply = Message::from_parts(
                reply_message_id.clone(),
                self.id.clone(),
                MessageSource::Model,
                None,
                blocks.clone(),
                false,
                "",
                None,
                now,
            );
            let has_tools = !tool_calls.is_empty();
            let mut events = vec![
                self.event(
                    now,
                    EventPayload::ModelRequested(ModelRequestedPayload {
                        turn_id: turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        message_ids: turn.context_message_ids.clone(),
                    }),
                ),
                self.event(
                    now,
                    EventPayload::ModelResponded(ModelRespondedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        content: blocks.clone(),
                        finish_reason: response_finish,
                        usage: None,
                    }),
                ),
                self.event(now, EventPayload::MessageAppended(reply.clone())),
            ];
            active.message_ids.push(reply_message_id.clone());
            turn.requested_committed = true;
            turn.responded = true;
            turn.finish_reason = Some(response_finish);
            if has_tools {
                turn.tool_calls = tool_calls.clone();
                let pending_calls: Vec<ToolCallId> =
                    tool_calls.iter().map(|call| call.call_id.clone()).collect();
                let trigger_message_id = turn.trigger_message_id.clone();
                let started_emitted = turn.started_emitted;
                let block_started = turn.block_started;
                active.current = CurrentPhase::ToolsRunning {
                    turn,
                    pending_calls,
                };
                state.active = Some(active);
                let mut volatile_events = Vec::new();
                if !started_emitted {
                    volatile_events.push(self.event(
                        now,
                        EventPayload::TurnStarted(TurnStartedPayload {
                            turn_id: turn_id.clone(),
                            trigger_message_id,
                            reply_message_id: reply_message_id.clone(),
                        }),
                    ));
                    if !blocks.is_empty() && !block_started {
                        volatile_events.push(self.event(
                            now,
                            EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
                                turn_id: turn_id.clone(),
                                reply_message_id: reply_message_id.clone(),
                                block_index: 0,
                                block_type: if has_tools {
                                    "tool_call".to_owned()
                                } else {
                                    "text".to_owned()
                                },
                            }),
                        ));
                    }
                }
                let durable = self.seal_durable(&mut state, events, vec![reply.clone()]);
                volatile_events.push(self.event(
                    now,
                    EventPayload::TurnCompleted(TurnCompletedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        message: reply,
                        finish_reason: response_finish,
                        usage: None,
                    }),
                ));
                let volatile = self.seal_volatile(volatile_events);
                let mut batches = vec![durable];
                if let Some(volatile) = volatile {
                    batches.push(volatile);
                }
                CompletedOutcome::StartTools { batches }
            } else {
                active.final_reply_message_id = Some(reply_message_id.clone());
                events.push(self.event(
                    now,
                    EventPayload::StepCheckpointed(StepCheckpointedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        consumed_message_ids: turn.consumed_message_ids.clone(),
                    }),
                ));
                turn.checkpointed = true;
                let volatile = self.seal_volatile(vec![self.event(
                    now,
                    EventPayload::TurnCompleted(TurnCompletedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        message: reply.clone(),
                        finish_reason: response_finish,
                        usage: None,
                    }),
                )]);
                let settled = Self::settled_from_active(&state, active, TurnOutcome::Completed);
                state.phase = ExecutionPhase::Idle;
                state.active_tools.clear();
                state.active_jobs.clear();
                CompletedOutcome::Settled {
                    events,
                    messages: vec![reply],
                    volatile,
                    settled: Box::new(settled),
                }
            }
        };
        match outcome {
            CompletedOutcome::Settled {
                events,
                messages,
                volatile,
                settled,
            } => {
                self.cancel_root_deadline();
                let observations = vec![ObservationEvent::turn_settled(&settled)];
                let durable = self.complete_with_observations(
                    events,
                    messages,
                    observations,
                    self.host.now(),
                );
                let mut batches = Vec::new();
                if let Some(durable) = durable {
                    batches.push(durable);
                }
                if let Some(volatile) = volatile {
                    batches.push(volatile);
                }
                self.publish(batches);
                self.try_start_activation(true);
            }
            CompletedOutcome::StartTools { batches } => {
                self.publish(batches);
                self.start_tools_dispatch();
            }
        }
    }

    fn handle_model_error(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        error: ModelError,
    ) {
        enum Action {
            Retry {
                delay_ms: u64,
            },
            Settled {
                events: Vec<EventEnvelope>,
                volatile: ThreadEventBatch,
                settled: Box<TurnSettled>,
            },
        }
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let max_model_retries = state.max_model_retries;
            let Some(active) = state.active.as_mut() else {
                return;
            };
            let CurrentPhase::ModelInFlight {
                turn,
                attempt_serial: current_serial,
                retries,
                ..
            } = &mut active.current
            else {
                return;
            };
            if *current_serial != attempt_serial || turn.turn_id != turn_id {
                return;
            }
            if error.retryable && *retries < max_model_retries {
                *retries += 1;
                let turn = TurnRuntime {
                    turn_id: turn.turn_id.clone(),
                    trigger_message_id: turn.trigger_message_id.clone(),
                    reply_message_id: turn.reply_message_id.clone(),
                    consumed_message_ids: turn.consumed_message_ids.clone(),
                    context_message_ids: turn.context_message_ids.clone(),
                    drive_name: turn.drive_name.clone(),
                    model_name: turn.model_name.clone(),
                    text: String::new(),
                    started_emitted: false,
                    block_started: false,
                    tool_accums: BTreeMap::new(),
                    tool_calls: Vec::new(),
                    finish_reason: None,
                    requested_committed: false,
                    responded: false,
                    checkpointed: false,
                };
                active.current = CurrentPhase::RetryWait {
                    turn,
                    retries: *retries,
                };
                Action::Retry {
                    delay_ms: error.retry_after_ms.unwrap_or(0),
                }
            } else {
                let now = self.host.now();
                let error_ref = agos_domain::TerminalErrorRef::non_retryable(
                    error.agos_code.clone(),
                    error.message.clone(),
                );
                let turn_id_owned = turn.turn_id.clone();
                let trigger_message_id = turn.trigger_message_id.clone();
                let reply_message_id = turn.reply_message_id.clone();
                let context_ids = turn.context_message_ids.clone();
                let durable_events = vec![
                    self.event(
                        now,
                        EventPayload::ModelRequested(ModelRequestedPayload {
                            turn_id: turn_id_owned.clone(),
                            trigger_message_id: trigger_message_id.clone(),
                            reply_message_id: reply_message_id.clone(),
                            message_ids: context_ids,
                        }),
                    ),
                    self.event(
                        now,
                        EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn_id_owned.clone(),
                            trigger_message_id,
                            reply_message_id,
                            error: error_ref.clone(),
                        }),
                    ),
                ];
                let volatile_events = vec![self.event(
                    now,
                    EventPayload::TurnFailed(TurnFailedPayload {
                        turn_id: turn_id_owned,
                        error: error_ref.clone(),
                    }),
                )];
                let turn = match &mut active.current {
                    CurrentPhase::ModelInFlight { turn, .. } => turn,
                    _ => unreachable!("validated model-in-flight phase"),
                };
                turn.requested_committed = true;
                let volatile = self
                    .seal_volatile(volatile_events)
                    .expect("turn failed event exists");
                let active_root = state
                    .active
                    .take()
                    .expect("active root exists at terminal failure");
                let settled = Self::settled_from_active(&state, active_root, TurnOutcome::Failed);
                state.phase = ExecutionPhase::Idle;
                state.active_tools.clear();
                state.active_jobs.clear();
                state.terminal_error = Some(error_ref.clone());
                state.pending_error_for_user = Some(error_ref);
                Action::Settled {
                    events: durable_events,
                    volatile,
                    settled: Box::new(settled),
                }
            }
        };
        match action {
            Action::Retry { delay_ms } => {
                let at = std::time::Instant::now()
                    + std::time::Duration::from_millis(delay_ms.min(60_000));
                self.host.schedule_retry(self.id.clone(), at);
            }
            Action::Settled {
                events,
                volatile,
                settled,
            } => {
                self.cancel_root_deadline();
                let observations = vec![ObservationEvent::turn_settled(&settled)];
                let durable = self.complete_with_observations(
                    events,
                    Vec::new(),
                    observations,
                    self.host.now(),
                );
                let mut batches = Vec::new();
                if let Some(durable) = durable {
                    batches.push(durable);
                }
                batches.push(volatile);
                self.publish(batches);
                self.try_start_activation(true);
            }
        }
    }

    pub(super) fn handle_retry_due(self: &Arc<Self>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            let Some(mut active) = state.active.take() else {
                return;
            };
            if matches!(active.current, CurrentPhase::AwaitingSlot { .. }) {
                state.active = Some(active);
                drop(state);
                self.host.request_wake(self.id.clone());
                return;
            }
            let CurrentPhase::RetryWait { turn, retries } = &active.current else {
                state.active = Some(active);
                return;
            };
            let retries = *retries;
            let turn = TurnRuntime {
                turn_id: turn.turn_id.clone(),
                trigger_message_id: turn.trigger_message_id.clone(),
                reply_message_id: turn.reply_message_id.clone(),
                consumed_message_ids: turn.consumed_message_ids.clone(),
                context_message_ids: turn.context_message_ids.clone(),
                drive_name: self.driver.driver_name().to_owned(),
                model_name: self.driver.model_name().to_owned(),
                text: String::new(),
                started_emitted: false,
                block_started: false,
                tool_accums: BTreeMap::new(),
                tool_calls: Vec::new(),
                finish_reason: None,
                requested_committed: false,
                responded: false,
                checkpointed: false,
            };
            state.attempt_counter = state.attempt_counter.wrapping_add(1);
            let attempt_serial = state.attempt_counter;
            let cancel = CancellationToken::new();
            let root = active.root.clone();
            let consumed = turn.consumed_message_ids.clone();
            let snapshot = Self::build_snapshot(&state, &self.hooks, &root, consumed, None);
            active.request_tool_sources = snapshot.tool_sources.clone();
            active.model_calls = active.model_calls.saturating_add(1);
            active.current = CurrentPhase::AwaitingSlot {
                turn,
                attempt_serial,
                cancel,
                retries,
                snapshot: Box::new(snapshot),
            };
            state.active = Some(active);
            true
        };
        if action {
            self.host.request_wake(self.id.clone());
        }
    }

    fn start_tools_dispatch(self: &Arc<Self>) {
        let plan = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(active) = state.active.as_ref() else {
                return;
            };
            let CurrentPhase::ToolsRunning { turn, .. } = &active.current else {
                return;
            };
            (
                state.task_context(),
                turn.turn_id.clone(),
                turn.reply_message_id.clone(),
                turn.tool_calls.clone(),
                active.request_tool_sources.clone(),
            )
        };
        let (task_context, turn_id, reply_message_id, tool_calls, sources) = plan;
        let owners = resolve_tool_sources(&sources, &task_context);
        let now = self.host.now();
        let (batch, dispatch) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(active) = state.active.as_mut() else {
                return;
            };
            let CurrentPhase::ToolsRunning {
                pending_calls,
                turn,
            } = &mut active.current
            else {
                return;
            };
            if pending_calls.len() != tool_calls.len() {
                return;
            }
            let mut events = Vec::new();
            let mut records = Vec::new();
            let mut dispatch = Vec::new();
            for call in &tool_calls {
                events.push(self.event(
                    now,
                    EventPayload::ToolCallStarted(ToolCallStartedPayload {
                        call_id: call.call_id.clone(),
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        provider_call_id: call.provider_call_id.clone(),
                        tool_name: call.name.clone(),
                        input: call.input.clone(),
                        idempotency_key: call.idempotency_key.clone(),
                        attempt: call.attempt,
                    }),
                ));
                active.tool_call_ids.push(call.call_id.clone());
                records.push(ToolCallRecord {
                    call_id: call.call_id.clone(),
                    turn_id: turn_id.clone(),
                    reply_message_id: reply_message_id.clone(),
                    provider_call_id: call.provider_call_id.clone(),
                    tool_name: call.name.clone(),
                    input: call.input.clone(),
                    idempotency_key: call.idempotency_key.clone(),
                    attempt: call.attempt,
                    started_at: now,
                });
                dispatch.push(call.clone());
            }
            let _ = turn;
            state.active_tools.extend(records);
            let batch = self.seal_durable(&mut state, events, Vec::new());
            (batch, dispatch)
        };
        self.publish(vec![batch]);
        self.host.begin_tools(self.id.clone());
        for call in dispatch {
            let tool_name = ToolName::new(call.name.clone());
            let allowed = task_context.tool_policy.allows(&tool_name);
            let call_id = call.call_id.clone();
            if !allowed {
                // Dispatch authorization: intercept before owner invocation so
                // no side effect, Job start, or idempotency lookup/record runs.
                let visible: Vec<&str> = owners.keys().map(|name| name.as_str()).collect();
                let message = permission_denied_message(
                    &task_context.tool_policy,
                    &visible,
                    tool_name.as_str(),
                );
                self.push_signal(Signal::ToolResult {
                    call_id,
                    turn_id: turn_id.clone(),
                    result: Ok(ToolExecution::error(message)),
                    duration_ms: 0,
                });
                continue;
            }
            let source = owners.get(&tool_name).map(|(source, _)| Arc::clone(source));
            let request = ToolCallRequest {
                call_id: call.call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_message_id.clone(),
                provider_call_id: call.provider_call_id.clone(),
                tool_name: tool_name.clone(),
                input: call.input.clone(),
                idempotency_key: call.idempotency_key.clone(),
                attempt: call.attempt,
            };
            match source {
                None => {
                    let result = Err(ToolError::new(format!(
                        "unknown tool {}",
                        tool_name.as_str()
                    ))
                    .with_code("unknown_tool"));
                    self.push_signal(Signal::ToolResult {
                        call_id,
                        turn_id: turn_id.clone(),
                        result,
                        duration_ms: 0,
                    });
                }
                Some(source) => {
                    let thread = Arc::clone(self);
                    let started_at = now;
                    let call_turn_id = turn_id.clone();
                    let ctx = task_context.clone();
                    self.host.spawn_blocking(Box::new(move || {
                        let result = source.start(request, &ctx);
                        let finished_at = thread.host.now();
                        let duration_ms = finished_at
                            .as_unix_millis()
                            .saturating_sub(started_at.as_unix_millis());
                        thread.push_signal(Signal::ToolResult {
                            call_id,
                            turn_id: call_turn_id,
                            result,
                            duration_ms,
                        });
                    }));
                }
            }
        }
    }

    fn handle_tool_result(
        self: &Arc<Self>,
        call_id: ToolCallId,
        turn_id: TurnId,
        result: Result<ToolExecution, ToolError>,
        duration_ms: u64,
    ) {
        let mut checkpoint_batches = Vec::new();
        let (batches, all_done) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(mut active) = state.active.take() else {
                return;
            };
            let valid = matches!(
                &active.current,
                CurrentPhase::ToolsRunning { turn, .. } if turn.turn_id == turn_id
            );
            if !valid {
                state.active = Some(active);
                return;
            }
            let Some(record_index) = state
                .active_tools
                .iter()
                .position(|record| record.call_id == call_id)
            else {
                state.active = Some(active);
                return;
            };
            let record = state.active_tools.remove(record_index);
            let now = self.host.now();
            let (event, message_content, is_error, tool_provenance) = match result {
                Ok(execution) => {
                    let status = if execution.is_error {
                        ToolCompletedStatus::Error
                    } else {
                        ToolCompletedStatus::Ok
                    };
                    (
                        EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
                            call_id: call_id.clone(),
                            status,
                            result: execution.result.clone(),
                            error: None,
                            duration_ms,
                        }),
                        execution.content,
                        execution.is_error,
                        Provenance::Tool {
                            name: record.tool_name.clone(),
                        },
                    )
                }
                Err(error) => {
                    let terminal = agos_domain::TerminalErrorRef::non_retryable(
                        error.agos_code.clone(),
                        error.message.clone(),
                    );
                    (
                        EventPayload::ToolCallFailed(ToolCallFailedPayload {
                            call_id: call_id.clone(),
                            error: terminal,
                        }),
                        error.message,
                        true,
                        Provenance::Tool {
                            name: record.tool_name.clone(),
                        },
                    )
                }
            };
            let result_message = Message::new(
                self.host.ids().next_message_id(),
                self.id.clone(),
                MessageSource::Tool {
                    name: record.tool_name.clone(),
                },
                vec![ContentBlock::tool_result(
                    call_id.clone(),
                    message_content,
                    is_error,
                    tool_provenance,
                )],
                false,
                call_id.as_str().to_owned(),
                now,
            );
            active.message_ids.push(result_message.id.clone());
            let events = vec![
                self.event(now, event),
                self.event(now, EventPayload::MessageAppended(result_message.clone())),
            ];
            let all_done = {
                let CurrentPhase::ToolsRunning {
                    pending_calls,
                    turn,
                } = &mut active.current
                else {
                    unreachable!("validated tools-running phase");
                };
                pending_calls.retain(|pending| pending != &call_id);
                turn.tool_calls.retain(|call| call.call_id != call_id);
                let all_done = pending_calls.is_empty();
                if all_done {
                    turn.checkpointed = true;
                }
                all_done
            };
            let batch = self.seal_durable(&mut state, events, vec![result_message]);
            if all_done {
                let turn_id = match &active.current {
                    CurrentPhase::ToolsRunning { turn, .. } => turn.turn_id.clone(),
                    _ => unreachable!(),
                };
                let reply_id = match &active.current {
                    CurrentPhase::ToolsRunning { turn, .. } => turn.reply_message_id.clone(),
                    _ => unreachable!(),
                };
                let consumed = match &active.current {
                    CurrentPhase::ToolsRunning { turn, .. } => turn.consumed_message_ids.clone(),
                    _ => unreachable!(),
                };
                let checkpoint_event = self.event(
                    now,
                    EventPayload::StepCheckpointed(StepCheckpointedPayload {
                        turn_id,
                        reply_message_id: reply_id,
                        consumed_message_ids: consumed,
                    }),
                );
                let checkpoint_batch =
                    self.seal_durable(&mut state, vec![checkpoint_event], Vec::new());
                checkpoint_batches.push(checkpoint_batch);
                active.tool_steps = active.tool_steps.saturating_add(1);
                active.current = CurrentPhase::BetweenSteps;
            }
            state.active = Some(active);
            (vec![batch], all_done)
        };
        self.publish(batches);
        if all_done {
            self.publish(checkpoint_batches);
            self.deliver_steers_at_boundary();
            self.host.end_tools(self.id.clone());
            self.begin_model_turn();
        }
    }

    pub(super) fn deliver_steers_at_boundary(self: &Arc<Self>) {
        let prepared = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.active.is_none() {
                return;
            }
            let pending = state.inbox.pending_items();
            let selected = Self::select_steer_batch(&pending);
            if selected.is_empty() {
                return;
            }
            let now = self.host.now();
            let mut events = Vec::new();
            let mut messages = Vec::new();
            let mut delivered_ids = Vec::new();
            let mut extra_ids = Vec::new();
            let mut core_state_dirty = false;
            let mut next_core_state = state.core_state.clone();
            let mut next_pending_error = state.pending_error_for_user.clone();
            for item in &selected {
                let message = Message::from_parts(
                    item.id.clone(),
                    self.id.clone(),
                    item.source.clone(),
                    Some(item.item_type),
                    item.content.clone(),
                    item.wake,
                    item.dedup_key.clone(),
                    item.metadata.clone(),
                    item.created_at,
                );
                if agos_domain::validate_special_message(&message).is_err() {
                    continue;
                }
                let is_user = item.item_type == ItemType::User;
                let delivered_message_id = message.id.clone();
                messages.push(message.clone());
                delivered_ids.push(delivered_message_id.clone());
                events.push(self.event(
                    now,
                    EventPayload::InboxDelivered(InboxDeliveredPayload {
                        inbox_id: item.id.clone(),
                        item_type: item.item_type,
                        message: message.clone(),
                    }),
                ));
                if is_user && let Some(error) = next_pending_error.clone() {
                    if next_core_state
                        .error_context_attached
                        .contains_key(&delivered_message_id)
                    {
                        next_pending_error = None;
                    } else {
                        match special::build_error_context_message(
                            &self.id,
                            self.host.ids().next_message_id(),
                            &error,
                            now,
                        ) {
                            Ok(context_message) => {
                                next_pending_error = None;
                                next_core_state.error_context_attached.insert(
                                    delivered_message_id.clone(),
                                    context_message.id.clone(),
                                );
                                core_state_dirty = true;
                                extra_ids.push(context_message.id.clone());
                                messages.push(context_message.clone());
                                events.push(self.event(
                                    now,
                                    EventPayload::MessageAppended(context_message.clone()),
                                ));
                            }
                            Err(_) => {
                                // Explicit degrade: retain the pending error for the
                                // next user delivery rather than consuming it.
                            }
                        }
                    }
                }
            }
            let state_payload = if core_state_dirty {
                match ThreadCoreStateUpdatedPayload::new(next_core_state.clone()) {
                    Ok(payload) => Some(payload),
                    Err(_) => return,
                }
            } else {
                None
            };
            let ids: Vec<MessageId> = selected.iter().map(|item| item.id.clone()).collect();
            if state.inbox.take_pending(&ids).is_err() {
                return;
            }
            state.core_state = next_core_state;
            state.pending_error_for_user = next_pending_error;
            if let Some(payload) = state_payload {
                events.push(self.event(now, EventPayload::ThreadCoreStateUpdated(payload)));
            }
            if let Some(active) = state.active.as_mut() {
                active.message_ids.extend(delivered_ids.clone());
                active.message_ids.extend(extra_ids);
                active.consumed_for_new_turn.extend(delivered_ids.clone());
            }
            (events, messages, delivered_ids, now)
        };
        let (events, messages, delivered_ids, now) = prepared;
        let observations: Vec<ObservationEvent> = delivered_ids
            .iter()
            .map(ObservationEvent::inbox_delivered)
            .collect();
        if let Some(batch) = self.complete_with_observations(events, messages, observations, now) {
            self.publish(vec![batch]);
        }
    }
}

fn map_finish_reason(reason: ModelFinishReason) -> FinishReason {
    match reason {
        ModelFinishReason::Stop => FinishReason::Stop,
        ModelFinishReason::Length => FinishReason::Length,
        ModelFinishReason::ToolCalls => FinishReason::ToolCalls,
        ModelFinishReason::ContentFilter => FinishReason::ContentFilter,
        ModelFinishReason::Error => FinishReason::Error,
        ModelFinishReason::Unknown => FinishReason::Unknown,
    }
}
