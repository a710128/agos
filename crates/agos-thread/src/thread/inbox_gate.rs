//! Inbox commands, activation, pre-response gates, and fence validation.
//!
//! Spec: docs/architecture/threads.md

use super::*;

impl Thread {
    fn effective_root_for_selected(
        &self,
        state: &ThreadState,
        selected: &[InboxItem],
    ) -> RootTurnKey {
        let first = &selected[0];
        let root_is_restart = first.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice
            )
        });
        let trigger = special::effective_root_trigger(
            &state.chain.logical_history(),
            &first.id,
            root_is_restart,
        );
        RootTurnKey {
            thread_id: self.id.clone(),
            trigger_message_id: trigger,
        }
    }

    pub(super) fn handle_enqueue_inbox(
        self: &Arc<Self>,
        item: InboxItem,
    ) -> Result<InboxItem, InboxError> {
        if special::validate_inbox_special(&item).is_err() {
            return Err(InboxError::Conflict);
        }
        let (stored, inserted, batch) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return Err(InboxError::Conflict);
            }
            let (stored, inserted) = state.inbox.enqueue(item.clone())?;
            if !inserted {
                return Ok(stored);
            }
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::InboxEnqueued(InboxEnqueuedPayload {
                    item: stored.clone(),
                }),
            );
            let batch = self.seal_durable(&mut state, vec![event], Vec::new());
            (stored, true, batch)
        };
        if inserted {
            self.publish(vec![batch]);
        }
        if stored.wake {
            self.try_start_activation(true);
        }
        Ok(stored)
    }

    pub(super) fn handle_cancel_inbox(self: &Arc<Self>, id: &MessageId) -> Result<(), InboxError> {
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.inbox.cancel(id)?;
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::InboxCancelled(agos_domain::InboxCancelledPayload {
                    inbox_id: id.clone(),
                    reason: agos_domain::InboxCancelReason::User,
                }),
            );
            self.seal_durable(&mut state, vec![event], Vec::new())
        };
        self.publish(vec![batch]);
        Ok(())
    }

    pub(super) fn handle_set_delivery(
        self: &Arc<Self>,
        id: &MessageId,
        delivery: Delivery,
    ) -> Result<(), InboxError> {
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.inbox.set_delivery(id, delivery)? {
                return Ok(());
            }
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
                    inbox_id: id.clone(),
                    delivery,
                }),
            );
            Some(self.seal_durable(&mut state, vec![event], Vec::new()))
        };
        if let Some(batch) = batch {
            self.publish(vec![batch]);
        }
        Ok(())
    }

    /// Run the wake-sync special-block boundary before gates/forks.
    ///
    /// Hooks are called with a frozen read-only snapshot outside the state
    /// lock; the lane validates proposals and appends at most one canonical
    /// block together with any generic extension-state updates in one durable
    /// batch.
    fn run_wake_sync(self: &Arc<Self>, root: &RootTurnKey) {
        let snapshot = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.phase == ExecutionPhase::GatePending
                || state.pending_gate.is_some()
                || state.active.is_some()
            {
                return;
            }
            let pending = state.inbox.pending_items();
            if pending.is_empty() || !pending.iter().any(|item| item.wake) {
                return;
            }
            let selected = Self::select_root_batch(&pending);
            if selected.first().map(|item| &item.id) != Some(&root.trigger_message_id) {
                return;
            }
            let root_is_restart = selected.first().is_some_and(|item| {
                item.content.iter().any(|block| {
                    matches!(
                        block,
                        ContentBlock::Special(special)
                            if special.kind == SpecialKind::RestartNotice
                    )
                })
            });
            (
                state.task_context(),
                state.task_tag.clone(),
                state.chain.logical_history(),
                self.hooks.context_hooks.clone(),
                root_is_restart,
            )
        };
        let (task_context, task_tag, history, hooks, root_is_restart) = snapshot;
        let effective_root =
            special::effective_root_trigger(&history, &root.trigger_message_id, root_is_restart);
        let wake_root = RootTurnKey {
            thread_id: self.id.clone(),
            trigger_message_id: effective_root.clone(),
        };
        let wake_ctx = WakeCtx {
            bot_id: self.bot_id.clone(),
            thread_id: self.id.clone(),
            root: wake_root.clone(),
            trigger_message_id: effective_root.clone(),
            task_tag,
            task_context: task_context.clone(),
            history: history.clone(),
            delivered_message_ids: Vec::new(),
            core_state: {
                let state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.core_state.clone()
            },
        };
        let now = self.host.now();
        let mut messages = Vec::new();
        let mut proposals = Vec::new();
        for hook in &hooks {
            proposals.extend(hook.special_proposals(&wake_ctx, SpecialBoundary::WakeSync));
        }
        let (accepted, filter_diagnostics) =
            special::filter_proposals(proposals, &history, Some(&effective_root), &[]);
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
        let executed = BTreeSet::new();
        let results = self.invoke_plugin_hooks_raw(
            ThreadHookStage::WakeSync,
            &history,
            Some(&wake_root),
            Some(&effective_root),
            &[],
            &task_context,
            0,
            &executed,
            now,
        );
        let previous_batch = messages.clone();
        let (accepted, diagnostics) = special::accept_plugin_results(
            results,
            ThreadHookStage::WakeSync,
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
        for hook in accepted {
            messages.extend(hook.messages);
        }
        if messages.is_empty() {
            return;
        }
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.pending_gate.is_some()
                || state.active.is_some()
            {
                return;
            }
            let events: Vec<EventEnvelope> = messages
                .iter()
                .map(|message| self.event(now, EventPayload::MessageAppended(message.clone())))
                .collect();
            if events.is_empty() {
                return;
            }
            self.seal_durable(&mut state, events, messages)
        };
        self.publish(vec![batch]);
    }

    pub(super) fn try_start_activation(self: &Arc<Self>, run_gate: bool) {
        let wake_root = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.phase == ExecutionPhase::GatePending
                || state.pending_gate.is_some()
                || state.active.is_some()
            {
                return;
            }
            let pending = state.inbox.pending_items();
            if pending.is_empty() || !pending.iter().any(|item| item.wake) {
                return;
            }
            let selected = Self::select_root_batch(&pending);
            let Some(first) = selected.first() else {
                return;
            };
            Some(RootTurnKey {
                thread_id: self.id.clone(),
                trigger_message_id: first.id.clone(),
            })
        };
        if let Some(root) = wake_root {
            self.run_wake_sync(&root);
        }
        let (ctx, gates, batch_ids, history, task_context, info) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.phase == ExecutionPhase::GatePending
                || state.pending_gate.is_some()
                || state.active.is_some()
            {
                return;
            }
            let pending = state.inbox.pending_items();
            if pending.is_empty() || !pending.iter().any(|item| item.wake) {
                return;
            }
            let selected = Self::select_root_batch(&pending);
            if selected.is_empty() {
                return;
            }
            let root = self.effective_root_for_selected(&state, &selected);
            let batch_ids: Vec<MessageId> = selected.iter().map(|item| item.id.clone()).collect();
            let trigger_messages: Vec<Message> = selected
                .iter()
                .map(|item| {
                    Message::from_parts(
                        item.id.clone(),
                        self.id.clone(),
                        item.source.clone(),
                        Some(item.item_type),
                        item.content.clone(),
                        item.wake,
                        item.dedup_key.clone(),
                        item.metadata.clone(),
                        item.created_at,
                    )
                })
                .collect();
            let ctx = PreResponseCtx {
                bot_id: self.bot_id.clone(),
                thread_id: self.id.clone(),
                root,
                origin: state.origin,
                task_tag: state.task_tag.clone(),
                now: self.host.now(),
                pending_inbox_ids: pending.iter().map(|item| item.id.clone()).collect(),
                trigger_messages,
            };
            (
                ctx,
                self.hooks.pre_response_gates.clone(),
                batch_ids,
                state.chain.logical_history(),
                state.task_context(),
                state.thread_info(),
            )
        };
        let mut pending_from_plugin: Option<GateId> = None;
        if run_gate && let Some(runtime) = &self.hooks.plugin_runtime {
            let executed = BTreeSet::new();
            let call = ThreadHookCall {
                stage: ThreadHookStage::PreResponseGate,
                thread: &info,
                root: Some(&ctx.root),
                trigger_message_id: Some(&ctx.root.trigger_message_id),
                history: &history,
                delivered_message_ids: &[],
                task_context: &task_context,
                occurrence: 0,
                executed_plugins: &executed,
                now: ctx.now,
                turn_settled: None,
                trigger_messages: &ctx.trigger_messages,
            };
            for result in runtime.invoke_hook(ThreadHookStage::PreResponseGate, &call) {
                if result.failed {
                    continue;
                }
                if let HookOutcome::Gate(PluginGateDecision::Pending(gate_id)) = result.outcome {
                    pending_from_plugin = Some(gate_id);
                    break;
                }
            }
        }
        if let Some(gate_id) = pending_from_plugin {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle == LifecycleState::Active
                && state.active.is_none()
                && state.pending_gate.is_none()
            {
                state.gate_fence = state.gate_fence.wrapping_add(1);
                let first_item_id = batch_ids
                    .first()
                    .cloned()
                    .expect("selected trigger batch is non-empty");
                state.pending_gate = Some(PendingGate {
                    gate_id,
                    root: ctx.root.clone(),
                    first_item_id,
                    batch_ids,
                });
                state.phase = ExecutionPhase::GatePending;
            }
            return;
        }
        if run_gate {
            for gate in gates {
                match gate.prepare_turn(&ctx, &*self.host) {
                    GateDecision::Proceed => {}
                    GateDecision::Pending(gate_id) => {
                        let mut state = self
                            .state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if state.lifecycle == LifecycleState::Active
                            && state.active.is_none()
                            && state.pending_gate.is_none()
                        {
                            state.gate_fence = state.gate_fence.wrapping_add(1);
                            let first_item_id = batch_ids
                                .first()
                                .cloned()
                                .expect("selected trigger batch is non-empty");
                            state.pending_gate = Some(PendingGate {
                                gate_id,
                                root: ctx.root.clone(),
                                first_item_id,
                                batch_ids,
                            });
                            state.phase = ExecutionPhase::GatePending;
                        }
                        return;
                    }
                }
            }
        }
        self.activate_root_after_gate(&ctx.root);
    }

    fn select_root_batch(pending: &[InboxItem]) -> Vec<InboxItem> {
        let mut selected: Vec<InboxItem> = pending
            .iter()
            .filter(|item| item.delivery == Delivery::Steer)
            .cloned()
            .collect();
        if let Some(queue_item) = pending.iter().find(|item| item.delivery == Delivery::Queue) {
            selected.push(queue_item.clone());
        }
        if selected.is_empty()
            && let Some(first) = pending.first()
        {
            selected.push(first.clone());
        }
        selected
    }

    pub(super) fn select_steer_batch(pending: &[InboxItem]) -> Vec<InboxItem> {
        pending
            .iter()
            .filter(|item| item.delivery == Delivery::Steer)
            .cloned()
            .collect()
    }

    fn activate_root_after_gate(self: &Arc<Self>, predicted_root: &RootTurnKey) {
        let (events, messages, deadline, delivered_ids, now) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.active.is_some()
                || state.pending_gate.is_some()
            {
                return;
            }
            let pending = state.inbox.pending_items();
            if pending.is_empty() {
                return;
            }
            let selected = Self::select_root_batch(&pending);
            if selected.is_empty() {
                return;
            }
            let root = self.effective_root_for_selected(&state, &selected);
            if &root != predicted_root {
                return;
            }
            let now = self.host.now();
            let mut events = Vec::new();
            let mut messages = Vec::new();
            let mut delivered_ids = Vec::new();
            let mut active_message_ids = Vec::new();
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
                messages.push(message.clone());
                delivered_ids.push(message.id.clone());
                active_message_ids.push(message.id.clone());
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
                        .contains_key(&message.id)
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
                                next_core_state
                                    .error_context_attached
                                    .insert(message.id.clone(), context_message.id.clone());
                                core_state_dirty = true;
                                active_message_ids.push(context_message.id.clone());
                                messages.push(context_message.clone());
                                events.push(self.event(
                                    now,
                                    EventPayload::MessageAppended(context_message.clone()),
                                ));
                            }
                            Err(_) => {
                                // Explicit degrade: keep the pending error for the
                                // next user delivery instead of dropping it.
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
            let active = ActiveRoot {
                root: root.clone(),
                turn_ids: Vec::new(),
                message_ids: active_message_ids,
                tool_call_ids: Vec::new(),
                final_reply_message_id: None,
                started_at: now,
                tool_steps: 0,
                model_calls: 0,
                consumed_for_new_turn: delivered_ids.clone(),
                request_tool_sources: Vec::new(),
                current: CurrentPhase::BetweenSteps,
            };
            state.active = Some(active);
            state.phase = ExecutionPhase::Working;
            let deadline = state.budgets.deadline_ms.map(|ms| (now, ms));
            (events, messages, deadline, delivered_ids, now)
        };
        let (events, messages, deadline, delivered_ids, now) =
            (events, messages, deadline, delivered_ids, now);
        if let Some((now, ms)) = deadline {
            self.schedule_root_deadline(now, ms);
        }
        let observations: Vec<ObservationEvent> = delivered_ids
            .iter()
            .map(ObservationEvent::inbox_delivered)
            .collect();
        if let Some(batch) = self.complete_with_observations(events, messages, observations, now) {
            self.publish(vec![batch]);
        }
        self.begin_model_turn();
    }

    pub(super) fn handle_gate_complete(self: &Arc<Self>, gate_id: GateId, outcome: GateOutcome) {
        // Full fence: validate gate id and the exact reviewed root identity and trigger
        // batch captured when the gate was requested.
        let root = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(pending) = &state.pending_gate else {
                return;
            };
            if pending.gate_id != gate_id {
                return;
            }
            let root = pending.root.clone();
            let expected_batch = pending.batch_ids.clone();
            let first_item_id = pending.first_item_id.clone();
            let pending_items = state.inbox.pending_items();
            let selected = Self::select_root_batch(&pending_items);
            let actual_batch: Vec<MessageId> =
                selected.iter().map(|item| item.id.clone()).collect();
            let root_still_valid = root.thread_id == self.id
                && actual_batch.first() == Some(&first_item_id)
                && actual_batch == expected_batch;
            state.pending_gate = None;
            if state.phase == ExecutionPhase::GatePending {
                state.phase = ExecutionPhase::Idle;
            }
            if state.lifecycle != LifecycleState::Active || !root_still_valid {
                None
            } else {
                Some(root)
            }
        };
        match outcome {
            GateOutcome::Ready => {
                if let Some(root) = root
                    && self.active_is_none()
                {
                    self.activate_root_after_gate(&root);
                }
            }
            GateOutcome::Declined | GateOutcome::Cancelled => {}
        }
    }

    fn active_is_none(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .is_none()
    }
}

#[cfg(test)]
mod pre_mutation_tests {
    use super::*;
    use crate::types::HistoryError;
    use agos_domain::{
        DeterministicIdGenerator, HistoryPage, HistoryQuery, IdGenerator, TerminalErrorRef,
    };
    use agos_model::{MockDriver, MockScript};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct NullHost {
        ids: DeterministicIdGenerator,
        now_ms: AtomicU64,
    }

    impl NullHost {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                ids: DeterministicIdGenerator::new(1_700_000_000_000),
                now_ms: AtomicU64::new(1_700_000_000_000),
            })
        }
    }

    impl ThreadHost for NullHost {
        fn submit_lane(&self, _thread: ThreadId, _cmd: ThreadCommand) {}
        fn spawn_blocking(&self, _job: BoxedTask) {}
        fn schedule_timer(&self, key: TimerKey, _at: std::time::Instant) -> TimerGuard {
            TimerGuard::new(key)
        }
        fn request_wake(&self, _thread: ThreadId) {}
        fn slot_released(&self, _thread: ThreadId) {}
        fn begin_wait(&self, _p: ThreadId, _c: ThreadId, _call: ToolCallId) -> WaitOutcome {
            WaitOutcome::Attached
        }
        fn end_wait(&self, _p: ThreadId, _c: ThreadId, _call: ToolCallId) {}
        fn schedule_retry(&self, _thread: ThreadId, _at: std::time::Instant) {}
        fn fork_from_point(
            &self,
            _point: ForkPoint,
            _opts: ForkOptions,
        ) -> Result<ThreadId, ForkError> {
            Err(ForkError::SourceUnavailable)
        }
        fn history(&self, _q: HistoryQuery) -> Result<HistoryPage, HistoryError> {
            Err(HistoryError::NotFound)
        }
        fn ids(&self) -> &dyn agos_domain::IdGenerator {
            &self.ids
        }
        fn now(&self) -> Timestamp {
            Timestamp::from_unix_millis(self.now_ms.fetch_add(1, Ordering::SeqCst))
        }
    }

    fn invalid_thread() -> (Arc<Thread>, InboxItem, RootTurnKey) {
        let host = NullHost::new();
        let bot_id = host.ids.next_bot_id();
        let thread_id = host.ids.next_thread_id();
        let config = ThreadConfig::new(
            bot_id,
            thread_id.clone(),
            host.clone(),
            Arc::new(MockDriver::new(MockScript::new(vec![]))),
        );
        let thread = Thread::new_root(config);
        let message_id = host.ids.next_message_id();
        let item = InboxItem::new(
            message_id.clone(),
            ItemType::User,
            Delivery::Steer,
            true,
            MessageSource::User,
            vec![ContentBlock::text("hello", Provenance::User)],
            "dedup",
            host.now(),
        );
        let root = RootTurnKey {
            thread_id,
            trigger_message_id: message_id,
        };
        {
            let mut state = thread.state.lock().unwrap();
            state.inbox.enqueue(item.clone()).unwrap();
            state.core_state.permissions = Some(CorePermissionsState {
                allowed: vec!["dup".to_owned(), "dup".to_owned()],
                forbidden: vec![],
                applied: true,
            });
            state.pending_error_for_user = Some(TerminalErrorRef::non_retryable(
                Some("probe".to_owned()),
                "pending error",
            ));
            state.phase = ExecutionPhase::Idle;
        }
        (thread, item, root)
    }

    #[test]
    fn inv_plg_6_activate_root_validation_failure_leaves_inbox_core_state_and_error() {
        let (thread, item, root) = invalid_thread();
        thread.activate_root_after_gate(&root);
        let state = thread.state.lock().unwrap();
        assert_eq!(state.inbox.pending_items().len(), 1);
        assert_eq!(state.inbox.pending_items()[0].id, item.id);
        assert!(state.active.is_none());
        assert_eq!(state.chain.logical_history().iter_messages().count(), 0);
        assert!(state.core_state.permissions.as_ref().unwrap().allowed.len() == 2);
        assert!(state.pending_error_for_user.is_some());
    }

    #[test]
    fn inv_plg_6_deliver_steers_validation_failure_leaves_inbox_core_state_and_error() {
        let (thread, item, root) = invalid_thread();
        {
            let mut state = thread.state.lock().unwrap();
            state.active = Some(ActiveRoot {
                root,
                turn_ids: Vec::new(),
                message_ids: Vec::new(),
                tool_call_ids: Vec::new(),
                final_reply_message_id: None,
                started_at: Timestamp::from_unix_millis(1),
                tool_steps: 0,
                model_calls: 0,
                consumed_for_new_turn: Vec::new(),
                request_tool_sources: Vec::new(),
                current: CurrentPhase::BetweenSteps,
            });
            state.phase = ExecutionPhase::Working;
        }
        thread.deliver_steers_at_boundary();
        let state = thread.state.lock().unwrap();
        assert_eq!(state.inbox.pending_items().len(), 1);
        assert_eq!(state.inbox.pending_items()[0].id, item.id);
        assert!(state.active.as_ref().unwrap().message_ids.is_empty());
        assert_eq!(state.chain.logical_history().iter_messages().count(), 0);
        assert!(state.core_state.permissions.as_ref().unwrap().allowed.len() == 2);
        assert!(state.pending_error_for_user.is_some());
    }
}
