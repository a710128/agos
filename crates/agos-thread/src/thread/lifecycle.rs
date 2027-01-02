//! Lifecycle commands: interrupt, terminate, and delete convergence.
//!
//! Spec: docs/architecture/threads.md

use super::*;

impl Thread {
    pub(super) fn handle_interrupt(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.stop_fenced = false;
            let had_gate = state.pending_gate.take().is_some();
            if state.phase == ExecutionPhase::GatePending {
                state.phase = ExecutionPhase::Idle;
            }
            let Some(active) = state.active.take() else {
                if had_gate {
                    state.phase = ExecutionPhase::Idle;
                }
                return;
            };
            let cancel = match &active.current {
                CurrentPhase::AwaitingSlot { cancel, .. }
                | CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            };
            let settled = Self::settled_from_active(&state, active, TurnOutcome::Cancelled);
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let reason = reason.unwrap_or_else(|| "user".to_owned());
            let error = agos_domain::TerminalErrorRef::non_retryable(
                Some("interrupted".to_owned()),
                format!("execution interrupted: {reason}"),
            );
            state.terminal_error = Some(error.clone());
            state.pending_error_for_user = Some(error);
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload { reason }),
            );
            let batch = self.seal_durable(&mut state, vec![event], Vec::new());
            Some((vec![batch], settled, cancel))
        };
        if let Some((batches, settled, cancel)) = action {
            self.cancel_root_deadline();
            if let Some(cancel) = cancel {
                cancel.cancel();
            }
            self.publish(batches);
            self.notify_settled(settled);
        }
    }

    pub(super) fn handle_terminate(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            state.pending_gate = None;
            state.lifecycle = LifecycleState::Terminated;
            let active = state.active.take();
            let cancel = active.as_ref().and_then(|active| match &active.current {
                CurrentPhase::AwaitingSlot { cancel, .. }
                | CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            });
            let cancelled_open_turns = active
                .as_ref()
                .map(|active| active.turn_ids.clone())
                .unwrap_or_default();
            let settled = active
                .map(|active| Self::settled_from_active(&state, active, TurnOutcome::Cancelled));
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let events = vec![
                self.event(
                    now,
                    EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                        reason: "terminate".to_owned(),
                    }),
                ),
                self.event(
                    now,
                    EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                        reason,
                        cancelled_open_turns,
                    }),
                ),
            ];
            let notify_closed = !state.closed_notified;
            state.closed_notified = true;
            (events, settled, cancel, notify_closed)
        };
        let (events, settled, cancel, notify_closed) = action;
        self.cancel_root_deadline();
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        // Observation hooks and their ledger batches are published before the
        // terminal event batch so storage validates them on the still-open thread.
        if let Some(settled) = settled {
            self.notify_settled(settled);
        }
        if notify_closed {
            self.notify_closed();
        }
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.seal_durable(&mut state, events, Vec::new())
        };
        self.publish(vec![batch]);
    }

    /// Delete a thread after its Bot was already deleted by emitting only the
    /// `thread.deleted` tombstone event permitted on a deleted Bot stream.
    pub(super) fn handle_delete_tombstone(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle == LifecycleState::Deleted {
                return;
            }
            state.pending_gate = None;
            state.lifecycle = LifecycleState::Deleted;
            let active = state.active.take();
            let cancel = active.as_ref().and_then(|active| match &active.current {
                CurrentPhase::AwaitingSlot { cancel, .. }
                | CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            });
            let settled = active
                .map(|active| Self::settled_from_active(&state, active, TurnOutcome::Cancelled));
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let events = vec![self.event(
                now,
                EventPayload::ThreadDeleted(ThreadDeletedPayload { reason }),
            )];
            let notify_closed = !state.closed_notified;
            state.closed_notified = true;
            (events, settled, cancel, notify_closed)
        };
        let (events, settled, cancel, notify_closed) = action;
        self.cancel_root_deadline();
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        if let Some(settled) = settled {
            self.notify_settled(settled);
        }
        if notify_closed {
            self.notify_closed();
        }
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.seal_durable(&mut state, events, Vec::new())
        };
        self.publish(vec![batch]);
    }

    pub(super) fn handle_delete(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle == LifecycleState::Deleted {
                return;
            }
            let was_active = state.lifecycle == LifecycleState::Active;
            state.pending_gate = None;
            state.lifecycle = LifecycleState::Deleted;
            let active = state.active.take();
            let cancel = active.as_ref().and_then(|active| match &active.current {
                CurrentPhase::AwaitingSlot { cancel, .. }
                | CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            });
            let cancelled_open_turns = active
                .as_ref()
                .map(|active| active.turn_ids.clone())
                .unwrap_or_default();
            let settled = active
                .map(|active| Self::settled_from_active(&state, active, TurnOutcome::Cancelled));
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let mut events = Vec::new();
            if was_active {
                events.push(self.event(
                    now,
                    EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                        reason: "delete".to_owned(),
                    }),
                ));
                events.push(self.event(
                    now,
                    EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                        reason: reason.clone(),
                        cancelled_open_turns,
                    }),
                ));
            }
            events.push(self.event(
                now,
                EventPayload::ThreadDeleted(ThreadDeletedPayload { reason }),
            ));
            let notify_closed = !state.closed_notified;
            state.closed_notified = true;
            (events, settled, cancel, notify_closed)
        };
        let (events, settled, cancel, notify_closed) = action;
        self.cancel_root_deadline();
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        if let Some(settled) = settled {
            self.notify_settled(settled);
        }
        if notify_closed {
            self.notify_closed();
        }
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.seal_durable(&mut state, events, Vec::new())
        };
        self.publish(vec![batch]);
    }

    /// Ephemeral retirement: run observation hooks in-process without storage
    /// persistence and keep the operation O(1) with no durable subscriber.
    pub fn notify_ephemeral_retired(self: &Arc<Self>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle == LifecycleState::Deleted {
                return;
            }
            state.pending_gate = None;
            state.lifecycle = LifecycleState::Deleted;
            let active = state.active.take();
            let cancel = active.as_ref().and_then(|active| match &active.current {
                CurrentPhase::AwaitingSlot { cancel, .. }
                | CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            });
            let settled = active
                .map(|active| Self::settled_from_active(&state, active, TurnOutcome::Cancelled));
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let notify_closed = !state.closed_notified;
            state.closed_notified = true;
            (settled, cancel, notify_closed)
        };
        let (settled, cancel, notify_closed) = action;
        self.cancel_root_deadline();
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        if let Some(settled) = settled {
            self.notify_observation_hook(
                ThreadHookStage::TurnSettled,
                CoreHookScope::RootTurn {
                    trigger_message_id: settled.root.trigger_message_id.clone(),
                },
                Some(&settled.root),
                Some(&settled.root.trigger_message_id),
                &[],
                Some(&settled),
                &[],
            );
        }
        if notify_closed {
            self.notify_observation_hook(
                ThreadHookStage::ThreadClosed,
                CoreHookScope::Thread,
                None,
                None,
                &[],
                None,
                &[],
            );
        }
    }
}
