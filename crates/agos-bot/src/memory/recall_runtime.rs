//! Recall gate and retrieval task runtime methods for `Inner`.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::queue::{BusySlot, RecallAttempt, RecallStage};
use crate::memory::recall::{RECALL_MARKER, RECALL_TASK_TAG};
use crate::memory::subsystem::Inner;
use crate::memory::tools::MemoryTools;
use agos_domain::{
    BotId, ContentBlock, Delivery, GateId, InboxItem, ItemType, MessageSource, Provenance,
    RootTurnKey, TaskTag, ThreadId, ThreadOrigin, Timestamp, TurnOutcome, TurnSettled,
};
use agos_thread::{
    Durability, ForkOptions, GateDecision, GateOutcome, Ownership, PreResponseCtx, PriorityPolicy,
    ProjectionScope, TaskAnchor, TaskBudgets, TaskOrigin, TaskSpec, TaskWindow, ThreadHost,
    ToolPolicy,
};
use std::sync::Arc;

const RECALL_MAX_TOOL_STEPS: u32 = 4;
const RECALL_MAX_MODEL_CALLS: u32 = 12;

impl Inner {
    pub(super) fn prepare_turn(
        self: &Arc<Self>,
        ctx: &PreResponseCtx,
        host: &dyn ThreadHost,
    ) -> GateDecision {
        if ctx.origin != ThreadOrigin::User || ctx.task_tag.is_some() {
            return GateDecision::Proceed;
        }
        if is_restart_trigger(&ctx.trigger_messages) {
            return GateDecision::Proceed;
        }
        let gate_id = host.ids().next_gate_id();
        {
            let mut state = self.lock_state();
            if state.shutting_down {
                return GateDecision::Proceed;
            }
            let Some(slot) = state.bots.get(&ctx.bot_id) else {
                return GateDecision::Proceed;
            };
            if slot.deleted {
                return GateDecision::Proceed;
            }
            let view = slot.view.snapshot();
            if !crate::memory::render::has_injectable_content(&view) {
                return GateDecision::Proceed;
            }
            if state.recall_seen.contains(&ctx.root) {
                return GateDecision::Proceed;
            }
            state.recall_seen.insert(ctx.root.clone());
            state.recall_results.remove(&ctx.root);
            if let Some(previous) = state.recall.remove(&ctx.root) {
                state.dec_busy(previous.busy);
                if let Some(task) = match previous.stage {
                    RecallStage::Active { task_thread } => Some(task_thread),
                    _ => None,
                } {
                    state.recall_by_task.remove(&task);
                }
                if let Some(timer) = previous.timer {
                    let _ = self.host.cancel_callback(timer);
                }
            }
            let attempt = RecallAttempt {
                gate_id: gate_id.clone(),
                root: ctx.root.clone(),
                bot_id: ctx.bot_id.clone(),
                trigger_messages: ctx.trigger_messages.clone(),
                stage: RecallStage::PendingSpawn,
                busy: BusySlot::Pending,
                timer: None,
                timed_out: false,
            };
            state.recall.insert(ctx.root.clone(), attempt);
            state.busy_pending += 1;
            self.cv.notify_all();
        }
        let timeout_at = Timestamp::from_unix_millis(
            self.host
                .now()
                .as_unix_millis()
                .saturating_add(self.config.recall_timeout_ms),
        );
        let weak = Arc::downgrade(self);
        let root_for_timer = ctx.root.clone();
        let timer = self.host.schedule_callback(
            timeout_at,
            Box::new(move || {
                if let Some(inner) = weak.upgrade() {
                    inner.on_recall_timeout(&root_for_timer);
                }
            }),
        );
        match timer {
            Ok(key) => {
                let mut state = self.lock_state();
                if let Some(attempt) = state.recall.get_mut(&ctx.root)
                    && attempt.gate_id == gate_id
                {
                    attempt.timer = Some(key);
                } else {
                    let _ = self.host.cancel_callback(key);
                }
            }
            Err(error) => {
                let mut state = self.lock_state();
                state.add_diagnostic(format!("recall_timer_failed: {error}"));
            }
        }
        let inner = Arc::clone(self);
        let root = ctx.root.clone();
        let bot_id = ctx.bot_id.clone();
        let source_thread = ctx.thread_id.clone();
        let gate = gate_id.clone();
        let spawned = std::thread::Builder::new()
            .name("agos-mem-recall".to_owned())
            .spawn(move || {
                inner.launch_recall(root, bot_id, source_thread, gate);
            });
        if spawned.is_err() {
            self.degrade_recall(&ctx.root, "recall_spawn_thread_failed".to_owned());
            return GateDecision::Proceed;
        }
        GateDecision::Pending(gate_id)
    }

    fn launch_recall(
        self: &Arc<Self>,
        root: RootTurnKey,
        bot_id: BotId,
        source_thread: ThreadId,
        gate_id: GateId,
    ) {
        let attempt = {
            let state = self.lock_state();
            if state.shutting_down {
                return;
            }
            let Some(attempt) = state.recall.get(&root) else {
                return;
            };
            if attempt.timed_out || attempt.gate_id != gate_id {
                return;
            }
            let Some(slot) = state.bots.get(&bot_id) else {
                return;
            };
            if slot.deleted {
                return;
            }
            (attempt.trigger_messages.clone(), slot.view.clone())
        };
        let (trigger_messages, view_handle) = attempt;
        let history = match self.history.thread_history(&bot_id, &source_thread) {
            Ok(history) => history,
            Err(error) => {
                self.degrade_recall(&root, format!("history_unavailable: {error}"));
                return;
            }
        };
        let view = view_handle.snapshot();
        let today = self.date_now();
        let instruction = crate::memory::recall::build_instruction(
            &self.config,
            &view,
            Some(&history),
            &trigger_messages,
            &today,
        );
        let spec = TaskSpec {
            bot_id: bot_id.clone(),
            title: format!("internal/retrieval {}", root.trigger_message_id.as_str()),
            origin: TaskOrigin::ForkFrom {
                source: source_thread.clone(),
            },
            options: ForkOptions {
                origin: ThreadOrigin::Automated,
                durability: Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                priority: PriorityPolicy::EqualSource,
                model_projection: ProjectionScope::TaskScoped(TaskWindow::new(
                    self.config.recall_recent,
                    TaskAnchor::TriggerBatch,
                )),
                driver: None,
                tool_policy: ToolPolicy::Allow(MemoryTools::read_only_tool_names()),
                task_tag: Some(TaskTag::new(RECALL_TASK_TAG)),
                budgets: TaskBudgets {
                    max_tool_steps: Some(RECALL_MAX_TOOL_STEPS),
                    max_model_calls: Some(RECALL_MAX_MODEL_CALLS),
                    deadline_ms: Some(self.config.recall_timeout_ms),
                },
                // Full task instruction is delivered exactly once by the wake
                // message below; no hint/task-instruction duplicate.
                hint: None,
            },
        };
        let task_thread = match self.host.spawn_task_thread(spec) {
            Ok(task_thread) => task_thread,
            Err(error) => {
                self.degrade_recall(&root, format!("task_spawn_failed: {error}"));
                return;
            }
        };
        let registered = {
            let mut state = self.lock_state();
            if state.shutting_down {
                false
            } else if let Some(attempt) = state.recall.get_mut(&root) {
                if attempt.timed_out || attempt.gate_id != gate_id {
                    false
                } else {
                    let old = attempt.busy;
                    attempt.stage = RecallStage::Active {
                        task_thread: task_thread.clone(),
                    };
                    attempt.busy = BusySlot::Active;
                    state.move_busy(old, BusySlot::Active);
                    state
                        .recall_by_task
                        .insert(task_thread.clone(), root.clone());
                    self.cv.notify_all();
                    true
                }
            } else {
                false
            }
        };
        if !registered {
            let _ = self.host.interrupt_thread(&task_thread);
            let _ = self.host.retire_thread(&task_thread);
            return;
        }
        let now = self.host.now();
        let item = InboxItem::from_parts(
            self.host.ids().next_message_id(),
            ItemType::Synthetic,
            Delivery::Steer,
            true,
            MessageSource::System,
            vec![ContentBlock::text(instruction, Provenance::System)],
            format!(
                "retrieval:{}:{}:{}",
                RECALL_MARKER,
                root.trigger_message_id.as_str(),
                now.as_unix_millis()
            ),
            None,
            now,
        );
        if let Err(error) = self
            .host
            .wake_thread(&task_thread, agos_thread::WakeInput::new(item))
        {
            self.degrade_recall(&root, format!("task_wake_failed: {error}"));
        }
    }

    fn degrade_recall(self: &Arc<Self>, root: &RootTurnKey, diagnostic: String) {
        struct FailInfo {
            bot_id: BotId,
            source: ThreadId,
            gate: GateId,
            busy: BusySlot,
            task: Option<ThreadId>,
            timer: Option<agos_thread::TimerKey>,
        }
        let mut fail: Option<FailInfo> = None;
        {
            let mut state = self.lock_state();
            state.add_diagnostic(diagnostic);
            if let Some(attempt) = state.recall.remove(root) {
                let task = match attempt.stage {
                    RecallStage::Active { task_thread } => Some(task_thread),
                    _ => None,
                };
                state.recall_by_task.retain(|_, value| value != root);
                state.recall_results.insert(root.clone(), None);
                fail = Some(FailInfo {
                    bot_id: attempt.bot_id.clone(),
                    source: root.thread_id.clone(),
                    gate: attempt.gate_id,
                    busy: attempt.busy,
                    task,
                    timer: attempt.timer,
                });
                if attempt.busy == BusySlot::Pending {
                    state.dec_busy(attempt.busy);
                }
            }
            self.cv.notify_all();
        }
        let Some(FailInfo {
            bot_id,
            source,
            gate,
            busy,
            task,
            timer,
        }) = fail
        else {
            return;
        };
        if let Some(timer) = timer {
            let _ = self.host.cancel_callback(timer);
        }
        if let Some(task_id) = task {
            let _ = self.host.interrupt_thread(&task_id);
            let _ = self.host.retire_thread(&task_id);
        }
        let _ = self
            .host
            .complete_turn_gate(&source, &gate, GateOutcome::Ready);
        if busy == BusySlot::Active {
            let mut state = self.lock_state();
            state.dec_busy(busy);
            self.cv.notify_all();
        }
        self.maybe_start_tidy(&bot_id);
        self.notify();
    }

    fn on_recall_timeout(self: &Arc<Self>, root: &RootTurnKey) {
        let mut fail: Option<(BotId, ThreadId, GateId, BusySlot, Option<ThreadId>)> = None;
        {
            let mut state = self.lock_state();
            if let Some(attempt) = state.recall.get_mut(root) {
                attempt.timed_out = true;
            }
            if let Some(attempt) = state.recall.remove(root) {
                let task = match attempt.stage {
                    RecallStage::Active { task_thread } => Some(task_thread),
                    _ => None,
                };
                state.recall_by_task.retain(|_, value| value != root);
                state.recall_results.insert(root.clone(), None);
                fail = Some((
                    attempt.bot_id.clone(),
                    root.thread_id.clone(),
                    attempt.gate_id,
                    attempt.busy,
                    task,
                ));
                if attempt.busy == BusySlot::Pending {
                    state.dec_busy(attempt.busy);
                }
            }
            self.cv.notify_all();
        }
        let Some((bot_id, source, gate, busy, task)) = fail else {
            return;
        };
        if let Some(task_id) = task {
            let _ = self.host.interrupt_thread(&task_id);
            let _ = self.host.retire_thread(&task_id);
        }
        let _ = self
            .host
            .complete_turn_gate(&source, &gate, GateOutcome::Ready);
        if busy == BusySlot::Active {
            let mut state = self.lock_state();
            state.dec_busy(busy);
            self.cv.notify_all();
        }
        self.maybe_start_tidy(&bot_id);
        self.notify();
    }

    pub(super) fn handle_recall_task_settled(self: &Arc<Self>, settled: &TurnSettled) {
        let task_thread = settled.thread_id.clone();
        let root = {
            let state = self.lock_state();
            state.recall_by_task.get(&task_thread).cloned()
        };
        let Some(root) = root else {
            let _ = self.host.retire_thread(&task_thread);
            return;
        };
        let (bot_id, gate_id) =
            match self.write_cached_recall_if_attempt(&root, &task_thread, settled) {
                Some(value) => value,
                None => {
                    let _ = self.host.retire_thread(&task_thread);
                    return;
                }
            };
        self.finish_recall_attempt(&root, &bot_id, &task_thread, &gate_id);
    }

    fn write_cached_recall_if_attempt(
        self: &Arc<Self>,
        root: &RootTurnKey,
        task_thread: &ThreadId,
        settled: &TurnSettled,
    ) -> Option<(BotId, GateId)> {
        let (bot_id, gate_id) = {
            let state = self.lock_state();
            let attempt = state.recall.get(root)?;
            if attempt.timed_out {
                return None;
            }
            match &attempt.stage {
                RecallStage::Active {
                    task_thread: active,
                } if active == task_thread => {}
                _ => return None,
            }
            (attempt.bot_id.clone(), attempt.gate_id.clone())
        };
        let mut cache = None;
        if settled.outcome == TurnOutcome::Completed
            && let Ok(history) = self.history.thread_history(&bot_id, task_thread)
            && let Some(text) = crate::memory::recall::final_reply_text(
                &history,
                settled.final_reply_message_id.as_ref(),
            )
        {
            let view_handle = {
                let state = self.lock_state();
                match state.bots.get(&bot_id) {
                    Some(slot) if !slot.deleted => Some(slot.view.clone()),
                    _ => None,
                }
            };
            if let Some(view_handle) = view_handle {
                let view = view_handle.snapshot();
                if let Ok(result) =
                    crate::memory::recall::parse_result(&text, &view, &self.config, root.clone())
                {
                    cache = Some(Some(result));
                }
            }
        }
        // Re-check the attempt was not timed out or replaced while parsing.
        let mut state = self.lock_state();
        let attempt = state.recall.get(root)?;
        if attempt.timed_out {
            return None;
        }
        match &attempt.stage {
            RecallStage::Active {
                task_thread: active,
            } if active == task_thread => {}
            _ => return None,
        }
        state.recall_results.insert(root.clone(), cache.flatten());
        Some((bot_id, gate_id))
    }

    fn finish_recall_attempt(
        self: &Arc<Self>,
        root: &RootTurnKey,
        bot_id: &BotId,
        task_thread: &ThreadId,
        gate_id: &GateId,
    ) {
        let Some((source, busy, timer)) = ({
            let mut state = self.lock_state();
            let attempt = state.recall.remove(root);
            state.recall_by_task.remove(task_thread);
            attempt.map(|attempt| (root.thread_id.clone(), attempt.busy, attempt.timer))
        }) else {
            let _ = self.host.retire_thread(task_thread);
            return;
        };
        if let Some(timer) = timer {
            let _ = self.host.cancel_callback(timer);
        }
        if busy == BusySlot::Pending {
            let mut state = self.lock_state();
            state.dec_busy(busy);
            self.cv.notify_all();
        }
        if busy == BusySlot::Active {
            let mut state = self.lock_state();
            state.busy_active = state.busy_active.saturating_sub(1);
            state.busy_retiring += 1;
        }
        let _ = self.host.retire_thread(task_thread);
        let _ = self
            .host
            .complete_turn_gate(&source, gate_id, GateOutcome::Ready);
        if busy == BusySlot::Active {
            let mut state = self.lock_state();
            state.busy_retiring = state.busy_retiring.saturating_sub(1);
            self.cv.notify_all();
        }
        self.maybe_start_tidy(bot_id);
        self.notify();
    }
}

fn is_restart_trigger(messages: &[agos_domain::Message]) -> bool {
    messages.iter().any(|message| {
        message.item_type == Some(agos_domain::ItemType::Synthetic)
            && message.metadata.as_ref().is_some_and(|value| {
                matches!(value, agos_domain::JsonValue::Object(map)
                    if matches!(map.get("notice"), Some(agos_domain::JsonValue::String(text)) if text == "restart"))
            })
    })
}
