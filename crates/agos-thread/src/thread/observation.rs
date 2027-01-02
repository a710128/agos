//! Observation preview, batch-visible ledger, and unpublished batch fencing.
//!
//! Spec: docs/architecture/threads.md

use super::*;

/// Explicit unpublished observation state for the source thread.
#[derive(Clone)]
pub(super) enum ObservationFence {
    /// Observation hooks are running over unsealed preview history.
    Preview(Arc<HistorySegment>),
    /// The source batch is sealed but synchronous `publish` has not finished.
    SealedUnpublished(Arc<HistorySegment>),
}

impl ObservationFence {
    fn head(&self) -> &Arc<HistorySegment> {
        match self {
            Self::Preview(head) | Self::SealedUnpublished(head) => head,
        }
    }
}

/// One observation hook invocation to be merged into a durable batch.
#[derive(Clone)]
pub(crate) struct ObservationEvent {
    pub(crate) stage: ThreadHookStage,
    pub(crate) scope: CoreHookScope,
    pub(crate) root: Option<RootTurnKey>,
    pub(crate) trigger: Option<MessageId>,
    pub(crate) delivered: Vec<MessageId>,
    pub(crate) turn_settled: Option<TurnSettled>,
    pub(crate) trigger_messages: Vec<Message>,
    pub(crate) legacy_observers: bool,
}

impl ObservationEvent {
    pub(crate) fn turn_settled(settled: &TurnSettled) -> Self {
        Self {
            stage: ThreadHookStage::TurnSettled,
            scope: CoreHookScope::RootTurn {
                trigger_message_id: settled.root.trigger_message_id.clone(),
            },
            root: Some(settled.root.clone()),
            trigger: Some(settled.root.trigger_message_id.clone()),
            delivered: Vec::new(),
            turn_settled: Some(settled.clone()),
            trigger_messages: Vec::new(),
            legacy_observers: true,
        }
    }

    pub(crate) fn thread_closed() -> Self {
        Self {
            stage: ThreadHookStage::ThreadClosed,
            scope: CoreHookScope::Thread,
            root: None,
            trigger: None,
            delivered: Vec::new(),
            turn_settled: None,
            trigger_messages: Vec::new(),
            legacy_observers: true,
        }
    }

    pub(crate) fn inbox_delivered(inbox_id: &MessageId) -> Self {
        Self {
            stage: ThreadHookStage::InboxDelivered,
            scope: CoreHookScope::Message {
                message_id: inbox_id.clone(),
            },
            root: None,
            trigger: Some(inbox_id.clone()),
            delivered: Vec::new(),
            turn_settled: None,
            trigger_messages: Vec::new(),
            legacy_observers: true,
        }
    }

    pub(crate) fn ephemeral_plugin_only(mut self) -> Self {
        self.legacy_observers = false;
        self
    }
}

impl Thread {
    /// Internal host/plugin preview view; external readers use `logical_history`.
    #[doc(hidden)]
    pub fn logical_history_for_host(&self) -> LogicalHistory {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(fence) = &state.observation_fence {
            return LogicalHistory::from_head(Some(fence.head().clone()));
        }
        state.chain.logical_history()
    }

    /// Internal plugin-host ledger view including pending observation records.
    #[doc(hidden)]
    pub fn core_ledger_for_host(&self) -> Vec<CoreHookExecution> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut records = state.core_ledger.clone();
        records.extend(state.pending_observation_ledger.iter().cloned());
        records
    }

    /// Whether a preview or sealed-unpublished observation batch currently
    /// fences fork capture and fork creation on this source thread.
    #[doc(hidden)]
    pub fn has_unpublished_observation(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .observation_fence
            .is_some()
    }

    fn clear_pending_observation(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.observation_fence = None;
        state.pending_observation_ledger.clear();
    }

    /// Clear the unpublished fence only after all subscribers have received
    /// the sealed batch synchronously during `publish`.
    pub(super) fn finish_observation_publish(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.observation_fence = None;
        state.pending_observation_ledger.clear();
    }

    fn stage_has_registered_hook(&self, stage: ThreadHookStage) -> bool {
        stage.core_stage().is_some()
            && self
                .hooks
                .plugin_runtime
                .as_ref()
                .is_some_and(|runtime| runtime.has_registered_hook(&self.bot_id, &self.id, stage))
    }

    fn observations_need_preview(&self, observations: &[ObservationEvent]) -> bool {
        observations
            .iter()
            .any(|observation| self.stage_has_registered_hook(observation.stage))
    }

    fn build_observation_preview(
        &self,
        parent: Option<Arc<HistorySegment>>,
        segment_id: SegmentId,
        events: &[EventEnvelope],
        messages: &[Message],
    ) -> Arc<HistorySegment> {
        match parent {
            Some(parent) => HistorySegment::append_child(
                &parent,
                segment_id,
                self.id.clone(),
                events.to_vec(),
                messages.to_vec(),
            ),
            None => Arc::new(HistorySegment::new(
                segment_id,
                self.id.clone(),
                None,
                events.to_vec(),
                messages.to_vec(),
            )),
        }
    }

    fn collect_observation_records(
        &self,
        observation: &ObservationEvent,
        preview: &Arc<HistorySegment>,
        now: Timestamp,
    ) -> Vec<CoreHookExecution> {
        let Some(core_stage) = observation.stage.core_stage() else {
            return Vec::new();
        };
        let (info, task_context, executed) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                state.thread_info(),
                state.task_context(),
                self.executed_plugin_ids(&state, &observation.scope, core_stage, 0),
            )
        };
        let history = LogicalHistory::from_head(Some(Arc::clone(preview)));
        let mut records = Vec::new();
        {
            if let Some(runtime) = &self.hooks.plugin_runtime {
                let call = ThreadHookCall {
                    stage: observation.stage,
                    thread: &info,
                    root: observation.root.as_ref(),
                    trigger_message_id: observation.trigger.as_ref(),
                    history: &history,
                    delivered_message_ids: &observation.delivered,
                    task_context: &task_context,
                    occurrence: 0,
                    executed_plugins: &executed,
                    now,
                    turn_settled: observation.turn_settled.as_ref(),
                    trigger_messages: &observation.trigger_messages,
                };
                let results = runtime.invoke_hook(observation.stage, &call);
                let (accepted, diagnostics) = special::accept_plugin_results(
                    results,
                    observation.stage,
                    &self.id,
                    now,
                    self.host.ids(),
                    &[],
                );
                for diagnostic in diagnostics {
                    self.host.record_diagnostic(format!(
                        "plugin hook proposal rejected for thread {}: {diagnostic}",
                        self.id
                    ));
                }
                for hook in accepted {
                    match Self::build_core_ledger(
                        observation.scope.clone(),
                        CoreHookOwner::Plugin {
                            plugin_id: hook.plugin_id,
                        },
                        core_stage,
                        0,
                        hook.outcome,
                        hook.block_ids,
                    ) {
                        Ok(record) => records.push(record),
                        Err(error) => self.host.record_diagnostic(format!(
                            "thread {} core observation ledger append rejected: {error}",
                            self.id
                        )),
                    }
                }
            }
        }
        records
    }

    pub(super) fn run_legacy_observers(&self, observations: &[ObservationEvent]) {
        if self.hooks.lifecycle_observers.is_empty() {
            return;
        }
        for observation in observations {
            if !observation.legacy_observers {
                continue;
            }
            match observation.stage {
                ThreadHookStage::TurnSettled => {
                    if let Some(settled) = &observation.turn_settled {
                        for observer in &self.hooks.lifecycle_observers {
                            observer.on_turn_settled(settled);
                        }
                    }
                }
                ThreadHookStage::ThreadClosed => {
                    for observer in &self.hooks.lifecycle_observers {
                        observer.on_thread_closed(&self.bot_id, &self.id);
                    }
                }
                ThreadHookStage::InboxDelivered => {
                    if let Some(inbox_id) = &observation.trigger {
                        for observer in &self.hooks.lifecycle_observers {
                            observer.on_inbox_delivered(&self.bot_id, &self.id, inbox_id);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// Run plugin observation hooks on preview history and merge their ledger
    /// into the same durable batch as terminal/delivery events. A preview fence
    /// is created only when this batch has an actually registered plugin
    /// observation hook; after seal it stays `SealedUnpublished` until
    /// `publish` has synchronously delivered the batch to every subscriber.
    pub(super) fn complete_with_observations(
        &self,
        mut events: Vec<EventEnvelope>,
        messages: Vec<Message>,
        observations: Vec<ObservationEvent>,
        now: Timestamp,
    ) -> Option<ThreadEventBatch> {
        let legacy_observations: Vec<ObservationEvent> = observations
            .iter()
            .filter(|observation| observation.legacy_observers)
            .cloned()
            .collect();
        if !self.observations_need_preview(&observations) {
            if events.is_empty() {
                if !legacy_observations.is_empty() {
                    self.run_legacy_observers(&legacy_observations);
                }
                return None;
            }
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let batch = self.seal_durable(&mut state, events, messages);
            drop(state);
            if !legacy_observations.is_empty() {
                self.pending_legacy_observers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .extend(legacy_observations);
            }
            return Some(batch);
        }
        let segment_id = self.host.ids().next_segment_id();
        let mut preview_events = events.clone();
        let mut records = Vec::new();
        let parent = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.chain.head.clone()
        };
        struct PendingFenceGuard<'a> {
            thread: &'a Thread,
            armed: bool,
        }
        impl Drop for PendingFenceGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.thread.clear_pending_observation();
                }
            }
        }
        let mut fence_guard = PendingFenceGuard {
            thread: self,
            armed: true,
        };
        for observation in observations {
            if !self.stage_has_registered_hook(observation.stage) {
                continue;
            }
            let preview = self.build_observation_preview(
                parent.clone(),
                segment_id.clone(),
                &preview_events,
                &messages,
            );
            {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.observation_fence = Some(ObservationFence::Preview(Arc::clone(&preview)));
            }
            let stage_records = self.collect_observation_records(&observation, &preview, now);
            for record in &stage_records {
                preview_events
                    .push(self.event(now, EventPayload::ThreadHookExecuted(record.clone())));
            }
            if !stage_records.is_empty() {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state
                    .pending_observation_ledger
                    .extend(stage_records.iter().cloned());
            }
            records.extend(stage_records);
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for record in records {
            self.push_core_ledger_record(&mut state, &mut events, now, record);
        }
        if events.is_empty() {
            state.pending_observation_ledger.clear();
            state.observation_fence = None;
            drop(state);
            fence_guard.armed = false;
            if !legacy_observations.is_empty() {
                self.run_legacy_observers(&legacy_observations);
            }
            return None;
        }
        let batch = self.seal_durable_with_id(&mut state, events, messages, segment_id);
        state.pending_observation_ledger.clear();
        state.observation_fence = state
            .chain
            .head
            .clone()
            .map(ObservationFence::SealedUnpublished);
        drop(state);
        if !legacy_observations.is_empty() {
            self.pending_legacy_observers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend(legacy_observations);
        }
        fence_guard.armed = false;
        Some(batch)
    }
}
