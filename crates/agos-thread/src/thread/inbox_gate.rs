//! Inbox commands, activation, pre-response gates, and fence validation.
//!
//! Spec: docs/architecture/threads.md

use super::*;

impl Thread {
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
                state.hook_state.clone(),
                self.hooks.context_hooks.clone(),
                root_is_restart,
            )
        };
        let (task_context, task_tag, history, hook_state, hooks, root_is_restart) = snapshot;
        let effective_root =
            special::effective_root_trigger(&history, &root.trigger_message_id, root_is_restart);
        let wake_root = RootTurnKey {
            thread_id: self.id.clone(),
            trigger_message_id: effective_root.clone(),
        };
        let wake_ctx = WakeCtx {
            bot_id: self.bot_id.clone(),
            thread_id: self.id.clone(),
            root: wake_root,
            trigger_message_id: effective_root.clone(),
            task_tag,
            task_context,
            history: history.clone(),
            delivered_message_ids: Vec::new(),
            hook_state,
        };
        let mut proposals = Vec::new();
        for hook in &hooks {
            proposals.extend(hook.special_proposals(&wake_ctx, SpecialBoundary::WakeSync));
        }
        if proposals.is_empty() {
            return;
        }
        let (mut accepted, state_updates) =
            special::filter_proposals(proposals, &history, Some(&effective_root), &[]);
        if accepted.len() > 1 {
            accepted.truncate(1);
        }
        let now = self.host.now();
        let mut messages = Vec::new();
        for proposal in &accepted {
            if let Ok(message) = special::proposal_message(
                &self.id,
                self.host.ids().next_message_id(),
                proposal,
                now,
            ) {
                messages.push(message);
            }
        }
        if messages.is_empty() && state_updates.is_empty() {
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
            let mut events: Vec<EventEnvelope> = messages
                .iter()
                .map(|message| self.event(now, EventPayload::MessageAppended(message.clone())))
                .collect();
            if self
                .apply_hook_state_updates(&mut state, &mut events, state_updates, now)
                .is_err()
            {
                return;
            }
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
        let (ctx, gates, batch_ids) = {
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
            let root = RootTurnKey {
                thread_id: self.id.clone(),
                trigger_message_id: first.id.clone(),
            };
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
            (ctx, self.hooks.pre_response_gates.clone(), batch_ids)
        };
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
                            state.pending_gate = Some(PendingGate {
                                gate_id,
                                root: ctx.root.clone(),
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
        let (batches, deadline, delivered_ids) = {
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
            let trigger_id = selected[0].id.clone();
            let root = RootTurnKey {
                thread_id: self.id.clone(),
                trigger_message_id: trigger_id.clone(),
            };
            if &root != predicted_root {
                return;
            }
            let now = self.host.now();
            let mut events = Vec::new();
            let mut messages = Vec::new();
            let mut delivered_ids = Vec::new();
            let mut active_message_ids = Vec::new();
            let ids: Vec<MessageId> = selected.iter().map(|item| item.id.clone()).collect();
            let items = match state.inbox.take_pending(&ids) {
                Ok(items) => items,
                Err(_) => return,
            };
            for item in items {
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
                if is_user && let Some(error) = state.pending_error_for_user.clone() {
                    if state
                        .hook_state
                        .message_value(&message.id, special::ERROR_CONTEXT_STATE_KEY)
                        .is_some()
                    {
                        state.pending_error_for_user = None;
                    } else {
                        match special::build_error_context_message(
                            &self.id,
                            self.host.ids().next_message_id(),
                            &error,
                            now,
                        ) {
                            Ok(context_message) => {
                                state.pending_error_for_user = None;
                                active_message_ids.push(context_message.id.clone());
                                messages.push(context_message.clone());
                                events.push(self.event(
                                    now,
                                    EventPayload::MessageAppended(context_message.clone()),
                                ));
                                match special::error_context_state_entry(
                                    &message.id,
                                    &context_message.id,
                                ) {
                                    Ok(entry) => {
                                        if self
                                            .apply_hook_state_updates(
                                                &mut state,
                                                &mut events,
                                                vec![entry],
                                                now,
                                            )
                                            .is_err()
                                        {
                                            continue;
                                        }
                                    }
                                    Err(_) => continue,
                                }
                            }
                            Err(_) => {
                                // Explicit degrade: keep the pending error for the
                                // next user delivery instead of dropping it.
                            }
                        }
                    }
                }
            }
            let batch = self.seal_durable(&mut state, events, messages);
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
                current: CurrentPhase::BetweenSteps,
            };
            state.active = Some(active);
            state.phase = ExecutionPhase::Working;
            let deadline = state.budgets.deadline_ms.map(|ms| (now, ms));
            (vec![batch], deadline, delivered_ids)
        };
        let (batches, deadline, delivered_ids) = (batches, deadline, delivered_ids);
        if let Some((now, ms)) = deadline {
            self.schedule_root_deadline(now, ms);
        }
        self.publish(batches);
        self.notify_inbox_delivered(&delivered_ids);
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
            let pending_items = state.inbox.pending_items();
            let selected = Self::select_root_batch(&pending_items);
            let actual_batch: Vec<MessageId> =
                selected.iter().map(|item| item.id.clone()).collect();
            let root_still_valid = root.thread_id == self.id
                && actual_batch.first() == Some(&root.trigger_message_id)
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
