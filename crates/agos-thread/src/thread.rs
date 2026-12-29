//! Thread state machine, per-thread serial lane, unified event source, hooks,
//! model lifecycle, inbox, recovery, and lifecycle operations.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/scheduler.md,
//! docs/architecture/persistence.md, docs/architecture/models.md
//!
//! Thread owns all in-memory Thread state and publishes ordered domain event
//! batches. It never accesses storage, performs I/O, spawns OS threads, sleeps,
//! or reads real wall-clock time; scheduler commands go directly through
//! `SchedulerApi`, and all blocking/extension work is delegated to the injected
//! shared executor and HookHost.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use agos_domain::events::{
    EventPayload, ExecutionInterruptedPayload, InboxCancelReasonPayload, InboxCancelledPayload,
    InboxDeliveredPayload, InboxDeliveryChangedPayload, InboxEnqueuedPayload, ItemTypePayload,
    JobCompletedStatusPayload, JobTypePayload, MessagePayload, ModelFailedPayload,
    ModelRequestPayload, ModelResponsePayload, ReferencedBackgroundJobPayload,
    StepCheckpointPayload, ThreadCreatedPayload, ThreadForkedBoundaryPayload,
    ThreadForkedCopiedPayload, ThreadForkedPayload, ThreadTombstonePayload, TombstoneCausePayload,
    TombstoneOperationPayload, ToolCallCompletedPayload, ToolCallFailedPayload,
    ToolCallStartedPayload, ToolCompletedStatusPayload, TurnBlockStartedPayload,
    TurnCompletedPayload, TurnFailedPayload, TurnResumedPayload, TurnStartedPayload,
    TurnTextDeltaPayload,
};
use agos_domain::{
    BotId, ContentBlock, CopiedFrom, DeliveryMode, ErrorInfo, EventEnvelope, FinishReason,
    InboxItem, InboxItemType, Message, MessageId, MessageItemType, MessageSource, Provenance,
    SubscribeOptions, SubscriptionHandle, ThreadEventBatch, ThreadId, ThreadStatus,
    ThreadSubscriber, Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use agos_model::{
    CancellationToken, ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelRequest,
    ToolCallDelta, ToolDefinition,
};
use agos_scheduler::{
    ApplyLifecycleCommand, EnqueueTurnCommand, FinishToolCallCommand, LifecycleOperation,
    MetricsSnapshotCommand, ModelCompletion, RequestId, RetryErrorInfo, RetryFailureOutcome,
    RetryFailureReport, RetryableModelFailureCommand, SchedulerApi, SchedulerError, ThreadPhase,
    TurnRequest,
};
use serde_json::{Value, json};

use crate::clock::{Clock, IdSource};
use crate::error::ThreadError;
use crate::executor::TaskExecutor;
use crate::hooks::{
    BackgroundPlanContext, ChildTurnFinishedContext, ChildTurnOutcome, CloseRemainingContext,
    CloseToolContext, HookHost, HookRegistry, LifecycleEventContext, RecoverNotificationsContext,
    RecoverRemainingContext, RecoverStaleToolContext, ThreadTimerKey, ToolCallRecord,
    ToolStartContext, ToolStartRequest, WakeContext,
};
use crate::payload::{
    content_to_payload, error_to_payload, inbox_item_to_payload, message_to_payload, value_to_json,
};
use crate::subscribe::SubscriberRegistry;

const RESTART_NOTICE_TEXT: &str = "The server restarted while you were working. Continue from where you left off without repeating completed work.";
const RESUME_EXHAUSTED_MESSAGE: &str =
    "Execution was interrupted repeatedly and will not be resumed automatically.";
const TOOL_UNAVAILABLE_MESSAGE: &str = "Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.";

/// Shared hook registry alias.
pub type SharedHookRegistry = Arc<RwLock<HookRegistry>>;

/// Injected dependencies of one Thread.
#[derive(Clone)]
pub struct ThreadDeps {
    /// Injected clock.
    pub clock: Arc<dyn Clock>,
    /// Shared deterministic identifier source.
    pub ids: IdSource,
    /// Direct pure-policy scheduler port.
    pub scheduler: Arc<dyn SchedulerApi>,
    /// Neutral model driver.
    pub driver: Arc<dyn ModelDriver>,
    /// Shared execution pool.
    pub executor: Arc<dyn TaskExecutor>,
    /// Fixed-order hook registry.
    pub hooks: SharedHookRegistry,
    /// HookHost capability port.
    pub host: Arc<dyn HookHost>,
}

/// Generic tool result passed to a Thread tool-completion transition.
#[derive(Debug, Clone)]
pub struct ToolOutcomeInput {
    /// Tool call identifier.
    pub call_id: ToolCallId,
    /// Completion status (`ok` or tool-level `error`).
    pub status: ToolCompletedStatusPayload,
    /// Structured result JSON.
    pub result: Option<Value>,
    /// Error details for tool-level error.
    pub error: Option<ErrorInfo>,
    /// Deterministic text content for the result message.
    pub content: String,
    /// Duration in milliseconds.
    pub duration_ms: u64,
    /// Whether to emit a step checkpoint automatically when the Step completes.
    pub auto_checkpoint: bool,
}

/// Request to enqueue a user Message into the Thread inbox.
#[derive(Debug, Clone)]
pub struct SendInput {
    /// Message source.
    pub source: MessageSource,
    /// Content blocks (must be text blocks).
    pub content: Vec<ContentBlock>,
    /// Whether delivery wakes the Thread.
    pub wake: bool,
    /// Steer or queue delivery mode.
    pub delivery: DeliveryMode,
    /// Optional dedup key; defaults to the allocated Message id.
    pub dedup_key: Option<String>,
}

/// Outcome of an inbox enqueue.
#[derive(Debug, Clone)]
pub struct EnqueueOutcome {
    /// Newly enqueued Message view or the original Message for duplicates.
    pub message: Message,
    /// Durable inbox item representation.
    pub item: InboxItem,
    /// True when the enqueue matched an existing item/message.
    pub deduplicated: bool,
    /// True when scheduling should start a new turn once the caller allows it.
    pub should_schedule: bool,
}

/// Snapshot of one Thread's authoritative in-memory state.
#[derive(Debug, Clone)]
pub struct ThreadView {
    /// Thread entity.
    pub thread: agos_domain::Thread,
    /// Canonical history messages.
    pub messages: Vec<Message>,
    /// Pending inbox items in enqueue order.
    pub inbox: Vec<InboxItem>,
}

/// Restored turn row facts used by restart recovery.
#[derive(Debug, Clone)]
pub struct RestoredTurn {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Trigger message identifier.
    pub trigger_message_id: MessageId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Context message identifiers recorded on model.requested.
    pub message_ids: Vec<MessageId>,
    /// Global storage sequence of model.requested, if any.
    pub requested_seq: Option<u64>,
    /// Global storage sequence of model.responded, if any.
    pub responded_seq: Option<u64>,
    /// Global storage sequence of model.failed, if any.
    pub failed_seq: Option<u64>,
    /// Terminal error of model.failed, if any.
    pub failed_error: Option<ErrorInfo>,
    /// Global storage sequence of step.checkpointed, if any.
    pub checkpointed_seq: Option<u64>,
}

/// Restored checkpoint row facts.
#[derive(Debug, Clone)]
pub struct RestoredCheckpoint {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Inbox message identifiers consumed by the Step.
    pub consumed_message_ids: Vec<MessageId>,
}

/// Restored terminal model error and the user message projection it targets.
#[derive(Debug, Clone)]
pub struct RestoredTerminalError {
    /// Terminal error details.
    pub error: ErrorInfo,
    /// Next user message after the error, if one was already delivered.
    pub target_message_id: Option<MessageId>,
}

/// Storage-independent input used by `Thread::restore`.
#[derive(Debug, Clone)]
pub struct ThreadRestoreInput {
    /// Thread entity metadata.
    pub thread: agos_domain::Thread,
    /// Canonical history messages in order.
    pub messages: Vec<Message>,
    /// Restored durable history events in stored order (re-indexed with fresh
    /// process-local `thread_seq` values by storage snapshot conversion).
    pub events: Vec<EventEnvelope>,
    /// Global storage first_seq per restored message (recovery-only fact).
    pub message_first_seqs: BTreeMap<MessageId, u64>,
    /// Pending inbox items in enqueue order.
    pub pending_inbox: Vec<InboxItem>,
    /// Generic tool call records in start order.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Restored turn rows.
    pub turns: Vec<RestoredTurn>,
    /// Restored checkpoints.
    pub checkpoints: Vec<RestoredCheckpoint>,
    /// Restored automatic resume attempt counts per trigger message.
    pub resume_counts: BTreeMap<MessageId, u32>,
    /// Latest turn.resumed storage sequence per trigger message.
    pub resume_max_seqs: BTreeMap<MessageId, u64>,
    /// Latest execution.interrupted storage sequence, if any.
    pub latest_interrupt_seq: Option<u64>,
    /// Latest terminal model error context.
    pub terminal_error: Option<RestoredTerminalError>,
    /// Whether pending wake work is suspended by a persisted user interrupt.
    pub interrupted_suspended: bool,
    /// Pending inbox ids previously force-steered via inbox control.
    pub steer_changed_inbox_ids: Vec<MessageId>,
}

/// Result of recovery events for one Thread.
#[derive(Debug, Clone, Default)]
pub struct RecoveryOutcome {
    /// Recovery event batch published (empty on idempotent repeat).
    pub events: Vec<EventEnvelope>,
    /// Whether the Thread has runnable work after recovery.
    pub runnable: bool,
    /// Fixed trigger message to use for the resumed turn, if any.
    pub fixed_trigger: Option<MessageId>,
    /// Successful resume summary.
    pub resumed: Option<RecoveryResume>,
    /// Exhausted resume summary.
    pub exhausted: Option<RecoveryExhausted>,
}

/// Summary of one automatic restart resume attempt.
#[derive(Debug, Clone)]
pub struct RecoveryResume {
    /// Trigger message identifier.
    pub trigger_message_id: MessageId,
    /// 1-based attempt number.
    pub attempt: u32,
    /// Restart notice inbox message id.
    pub notice_message_id: MessageId,
}

/// Summary of one exhausted restart resume budget.
#[derive(Debug, Clone)]
pub struct RecoveryExhausted {
    /// Trigger message identifier.
    pub trigger_message_id: MessageId,
    /// Turn identifier of the terminal model.failed.
    pub turn_id: TurnId,
    /// Reply message identifier of the terminal model.failed.
    pub reply_message_id: MessageId,
}

/// Input to `Thread::recover`.
#[derive(Debug, Clone)]
pub struct RecoveryInput {
    /// Current timestamp stamped on recovery events.
    pub now: Timestamp,
    /// Maximum automatic restart resume attempts per trigger cycle.
    pub max_restart_resume_attempts: u32,
}

/// Close operation requested by kernel lifecycle orchestration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseOperation {
    /// Monotonic active/terminated -> terminated.
    Terminate,
    /// Monotonic active/terminated -> deleted.
    Delete,
}

/// Result of one Thread close transition.
#[derive(Debug, Clone, Default)]
pub struct CloseOutcome {
    /// Whether this Thread transitioned to a new terminal status.
    pub affected: bool,
    /// Published close event batch.
    pub events: Vec<EventEnvelope>,
}

/// Result of one Thread background conversion.
#[derive(Debug, Clone, Default)]
pub struct BackgroundOutcome {
    /// Converted tool call ids in start order.
    pub backgrounded_tool_call_ids: Vec<ToolCallId>,
    /// Published conversion batch.
    pub events: Vec<EventEnvelope>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DeliveryKind {
    Initial,
    Continuation,
}

#[derive(Clone)]
struct TurnMeta {
    turn_id: TurnId,
    trigger_message_id: MessageId,
    reply_message_id: MessageId,
    consumed_message_ids: Vec<MessageId>,
    delivery: DeliveryKind,
    fixed_trigger: bool,
    prepared: bool,
    model_requested: bool,
    block_started: bool,
    context_contributions: Vec<Message>,
}

struct StepState {
    turn_id: TurnId,
    reply_message_id: MessageId,
    consumed_message_ids: Vec<MessageId>,
    pending: BTreeSet<ToolCallId>,
}

struct ModelLease {
    cancellation: CancellationToken,
}

struct TerminalErrorState {
    error: ErrorInfo,
    target_message_id: Option<MessageId>,
}

struct ThreadState {
    bot_id: BotId,
    entity: agos_domain::Thread,
    status: ThreadStatus,
    messages: Vec<Message>,
    message_first_seqs: BTreeMap<MessageId, u64>,
    pending_inbox: Vec<InboxItem>,
    tool_calls: BTreeMap<ToolCallId, ToolCallRecord>,
    tool_start_order: Vec<ToolCallId>,
    turns: BTreeMap<TurnId, TurnMeta>,
    step: Option<StepState>,
    next_thread_seq: u64,
    terminal_error: Option<TerminalErrorState>,
    resume_counts: BTreeMap<MessageId, u32>,
    resume_max_seqs: BTreeMap<MessageId, u64>,
    latest_interrupt_seq: Option<u64>,
    interrupted_suspended: bool,
    steer_changed: BTreeSet<MessageId>,
    consumed_message_ids: BTreeSet<MessageId>,
    model_leases: BTreeMap<RequestId, ModelLease>,
    recovery_fixed_trigger: Option<MessageId>,
    restore_turns: Vec<RestoredTurn>,
    restore_checkpoints: Vec<RestoredCheckpoint>,
    history_events: Vec<EventEnvelope>,
    hook_diagnostics: Vec<String>,
    created_published: bool,
    recovery_ran: bool,
}

impl ThreadState {
    fn new(bot_id: BotId, entity: agos_domain::Thread) -> Self {
        let status = entity.status();
        Self {
            bot_id,
            entity,
            status,
            messages: Vec::new(),
            message_first_seqs: BTreeMap::new(),
            pending_inbox: Vec::new(),
            tool_calls: BTreeMap::new(),
            tool_start_order: Vec::new(),
            turns: BTreeMap::new(),
            step: None,
            next_thread_seq: 0,
            terminal_error: None,
            resume_counts: BTreeMap::new(),
            resume_max_seqs: BTreeMap::new(),
            latest_interrupt_seq: None,
            interrupted_suspended: false,
            steer_changed: BTreeSet::new(),
            consumed_message_ids: BTreeSet::new(),
            model_leases: BTreeMap::new(),
            recovery_fixed_trigger: None,
            restore_turns: Vec::new(),
            restore_checkpoints: Vec::new(),
            history_events: Vec::new(),
            hook_diagnostics: Vec::new(),
            created_published: false,
            recovery_ran: false,
        }
    }

    fn bump_seq(&mut self) -> u64 {
        self.next_thread_seq = self.next_thread_seq.saturating_add(1);
        self.next_thread_seq
    }

    fn pending_waking(&self) -> Vec<&InboxItem> {
        if self.interrupted_suspended {
            return Vec::new();
        }
        self.pending_inbox
            .iter()
            .filter(|item| item.wake || self.steer_changed.contains(&item.id))
            .collect()
    }

    fn find_duplicate_inbox(&self, item: &InboxItem) -> Option<(InboxItem, Message)> {
        let dedup = effective_dedup(&item.dedup_key, &item.id);
        if let Some(existing) = self.pending_inbox.iter().find(|pending| {
            pending.id == item.id || effective_dedup(&pending.dedup_key, &pending.id) == dedup
        }) {
            return Some((
                existing.clone(),
                message_from_item(self.entity.id(), existing),
            ));
        }
        if let Some(existing) = self
            .messages
            .iter()
            .find(|message| message.id() == &item.id || message.dedup_key() == dedup)
        {
            let existing_item = inbox_item_from_message(item, existing);
            return Some((existing_item, existing.clone()));
        }
        None
    }

    fn open_model_turns(&self) -> Vec<TurnMeta> {
        self.turns
            .values()
            .filter(|meta| meta.model_requested)
            .cloned()
            .collect()
    }

    fn has_unconsumed_delivered_trigger(&self) -> bool {
        // Any wake-delivered user message not yet consumed by a model request is pending work.
        self.messages.iter().any(|message| {
            message.item_type() == Some(MessageItemType::User)
                && message.wake()
                && !self.consumed_message_ids.contains(message.id())
        })
    }
}

type LaneJob = Box<dyn FnOnce(&Arc<ThreadInner>) + Send + 'static>;

pub(crate) struct ThreadInner {
    pub(crate) id: ThreadId,
    pub(crate) bot_id: BotId,
    pub(crate) deps: ThreadDeps,
    state: Mutex<ThreadState>,
    subscribers: SubscriberRegistry,
    lane: Mutex<VecDeque<LaneJob>>,
    draining: AtomicBool,
    shutdown: AtomicBool,
}

/// Handle to a Thread live execution lane and event source.
#[derive(Clone)]
pub struct Thread {
    inner: Arc<ThreadInner>,
}

/// Mutable Thread view available inside one lane transaction.
pub struct ThreadTxn<'a> {
    inner: &'a Arc<ThreadInner>,
    state: &'a mut ThreadState,
    events: Vec<(u64, EventPayload, Option<CopiedFrom>)>,
    post_actions: Vec<Box<dyn FnOnce() + Send + 'static>>,
    now: Timestamp,
}

impl<'a> ThreadTxn<'a> {
    fn new(inner: &'a Arc<ThreadInner>, state: &'a mut ThreadState) -> Self {
        Self {
            inner,
            state,
            events: Vec::new(),
            post_actions: Vec::new(),
            now: inner.deps.clock.now(),
        }
    }

    /// Thread identifier.
    pub fn thread_id(&self) -> ThreadId {
        self.inner.id.clone()
    }

    /// Owning Bot identifier.
    pub fn bot_id(&self) -> BotId {
        self.inner.bot_id.clone()
    }

    /// Current lifecycle status.
    pub fn status(&self) -> ThreadStatus {
        self.state.status
    }

    /// Thread entity metadata.
    pub fn entity(&self) -> &agos_domain::Thread {
        &self.state.entity
    }

    /// Transaction timestamp.
    pub fn now(&self) -> Timestamp {
        self.now
    }

    /// Shared id source.
    pub fn ids(&self) -> IdSource {
        self.inner.deps.ids.clone()
    }

    /// Canonical history messages.
    pub fn messages(&self) -> &[Message] {
        &self.state.messages
    }

    /// Pending inbox items.
    pub fn pending_inbox(&self) -> &[InboxItem] {
        &self.state.pending_inbox
    }

    /// All generic tool call records keyed by call id.
    pub fn tool_calls(&self) -> &BTreeMap<ToolCallId, ToolCallRecord> {
        &self.state.tool_calls
    }

    /// Fetch one generic tool call record.
    pub fn tool_call(&self, call_id: &ToolCallId) -> Option<&ToolCallRecord> {
        self.state.tool_calls.get(call_id)
    }

    /// Started tool calls in start order.
    pub fn started_tool_calls(&self) -> Vec<ToolCallRecord> {
        self.state
            .tool_start_order
            .iter()
            .filter_map(|call_id| self.state.tool_calls.get(call_id))
            .filter(|record| record.status == ToolCallStatus::Started)
            .cloned()
            .collect()
    }

    /// Emit one extension/domain event into the current batch.
    pub fn emit_event(&mut self, payload: EventPayload) -> u64 {
        self.emit_event_with_copied(payload, None)
    }

    /// Emit one event carrying a fork `copied_from` marker.
    pub fn emit_event_with_copied(
        &mut self,
        payload: EventPayload,
        copied_from: Option<CopiedFrom>,
    ) -> u64 {
        let seq = self.state.bump_seq();
        self.events.push((seq, payload, copied_from));
        seq
    }

    /// Allocate a new Message id.
    pub fn next_message_id(&self) -> MessageId {
        self.inner.deps.ids.next_message_id()
    }

    /// Allocate a new Turn id.
    pub fn next_turn_id(&self) -> TurnId {
        self.inner.deps.ids.next_turn_id()
    }

    /// Allocate a new ToolCall id.
    pub fn next_tool_call_id(&self) -> ToolCallId {
        self.inner.deps.ids.next_tool_call_id()
    }

    /// Append a canonical message and emit `message.appended`.
    pub fn append_message(&mut self, message: Message) -> Result<u64, ThreadError> {
        let payload = EventPayload::MessageAppended(message_to_payload(&message)?);
        let seq = self.emit_event(payload);
        self.state
            .message_first_seqs
            .insert(message.id().clone(), seq);
        self.state.messages.push(message);
        Ok(seq)
    }

    /// Enqueue a durable inbox item, reconciling duplicates without events.
    pub fn enqueue_inbox(&mut self, item: InboxItem) -> Result<TxInboxOutcome, ThreadError> {
        let mut item = item;
        item.dedup_key = effective_dedup(&item.dedup_key, &item.id);
        if let Some((existing_item, existing_message)) = self.state.find_duplicate_inbox(&item) {
            return Ok(TxInboxOutcome {
                message: existing_message,
                item: existing_item,
                deduplicated: true,
                emitted: false,
            });
        }
        let payload = EventPayload::InboxEnqueued(InboxEnqueuedPayload {
            item: inbox_item_to_payload(&item)?,
        });
        self.emit_event(payload);
        let message = message_from_item(&self.inner.id, &item);
        if item.wake {
            self.state.interrupted_suspended = false;
        }
        self.state.pending_inbox.push(item.clone());
        Ok(TxInboxOutcome {
            message,
            item,
            deduplicated: false,
            emitted: true,
        })
    }

    /// Deliver pending inbox items in order and emit `inbox.delivered`.
    pub fn deliver_pending(&mut self, ids: &[MessageId]) -> Result<Vec<Message>, ThreadError> {
        let mut messages = Vec::with_capacity(ids.len());
        for inbox_id in ids {
            let Some(position) = self
                .state
                .pending_inbox
                .iter()
                .position(|item| &item.id == inbox_id)
            else {
                return Err(ThreadError::InboxConflict(format!(
                    "inbox item {inbox_id} is not pending in thread {}",
                    self.inner.id
                )));
            };
            let item = self.state.pending_inbox.remove(position);
            let message = message_from_item(&self.inner.id, &item);
            let item_type = match item.item_type {
                InboxItemType::User => ItemTypePayload::User,
                InboxItemType::Synthetic => ItemTypePayload::Synthetic,
            };
            let payload = EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: inbox_id.to_string(),
                item_type,
                message: message_to_payload(&message)?,
            });
            let seq = self.emit_event(payload);
            if message.item_type() == Some(MessageItemType::User)
                && let Some(error) = self.state.terminal_error.as_mut()
                && error.target_message_id.is_none()
            {
                error.target_message_id = Some(message.id().clone());
            }
            self.state
                .message_first_seqs
                .insert(message.id().clone(), seq);
            self.state.messages.push(message.clone());
            messages.push(message);
        }
        Ok(messages)
    }

    /// Cancel one pending inbox item and emit `inbox.cancelled`.
    pub fn cancel_pending_inbox(
        &mut self,
        inbox_id: &MessageId,
        reason: InboxCancelReasonPayload,
    ) -> Result<(), ThreadError> {
        let Some(position) = self
            .state
            .pending_inbox
            .iter()
            .position(|item| &item.id == inbox_id)
        else {
            return Err(ThreadError::InboxConflict(format!(
                "inbox item {inbox_id} is not pending"
            )));
        };
        self.state.pending_inbox.remove(position);
        let payload = EventPayload::InboxCancelled(InboxCancelledPayload {
            inbox_id: inbox_id.to_string(),
            reason,
        });
        self.emit_event(payload);
        Ok(())
    }

    /// Change pending inbox delivery and emit `inbox.delivery.changed`.
    pub fn change_inbox_delivery(
        &mut self,
        inbox_id: &MessageId,
        delivery: DeliveryMode,
    ) -> Result<(), ThreadError> {
        let Some(item) = self
            .state
            .pending_inbox
            .iter_mut()
            .find(|item| &item.id == inbox_id)
        else {
            return Err(ThreadError::InboxConflict(format!(
                "inbox item {inbox_id} is not pending"
            )));
        };
        if item.delivery == delivery {
            return Err(ThreadError::InboxConflict(format!(
                "inbox item {inbox_id} already has delivery {}",
                delivery.as_str()
            )));
        }
        item.delivery = delivery;
        if delivery == DeliveryMode::Steer {
            self.state.steer_changed.insert(inbox_id.clone());
            self.state.interrupted_suspended = false;
        }
        let payload = EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
            inbox_id: inbox_id.to_string(),
            delivery: match delivery {
                DeliveryMode::Steer => agos_domain::events::DeliveryPayload::Steer,
                DeliveryMode::Queue => agos_domain::events::DeliveryPayload::Queue,
            },
        });
        self.emit_event(payload);
        Ok(())
    }

    /// Record a started tool call and emit `tool.call.started`.
    pub fn start_tool_call(&mut self, request: &ToolStartRequest) -> Result<u64, ThreadError> {
        let record = ToolCallRecord {
            call_id: request.call_id.clone(),
            turn_id: request.turn_id.clone(),
            reply_message_id: request.reply_message_id.clone(),
            provider_call_id: request.provider_call_id.clone(),
            tool_name: request.tool_name.clone(),
            input: request.input.clone(),
            idempotency_key: request.idempotency_key.clone(),
            status: ToolCallStatus::Started,
            result: None,
            error: None,
            started_at: self.now,
            finished_at: None,
        };
        let payload = EventPayload::ToolCallStarted(ToolCallStartedPayload {
            call_id: request.call_id.to_string(),
            turn_id: request.turn_id.to_string(),
            reply_message_id: request.reply_message_id.to_string(),
            provider_call_id: request.provider_call_id.clone(),
            tool_name: request.tool_name.clone(),
            input: value_to_json(request.input.clone()),
            idempotency_key: request.idempotency_key.clone(),
            attempt: request.attempt,
        });
        let seq = self.emit_event(payload);
        self.state.tool_calls.insert(record.call_id.clone(), record);
        self.state.tool_start_order.push(request.call_id.clone());
        Ok(seq)
    }

    /// Emit a terminal tool failed event and update the generic record, without
    /// appending the result message (used by deterministic close hooks).
    pub fn fail_tool_event_only(
        &mut self,
        call_id: &ToolCallId,
        error: ErrorInfo,
    ) -> Result<(), ThreadError> {
        let Some(record) = self.state.tool_calls.get_mut(call_id) else {
            return Ok(());
        };
        if record.status != ToolCallStatus::Started {
            return Ok(());
        }
        record.status = ToolCallStatus::Failed;
        record.error = Some(error.clone());
        record.finished_at = Some(self.now);
        let payload = EventPayload::ToolCallFailed(ToolCallFailedPayload {
            call_id: call_id.to_string(),
            error: error_to_payload(&error),
        });
        self.emit_event(payload);
        Ok(())
    }

    /// Append the canonical tool result message for a terminal call.
    pub fn append_tool_result_message(
        &mut self,
        call_id: &ToolCallId,
        content: String,
        is_error: bool,
    ) -> Result<u64, ThreadError> {
        let Some(record) = self.state.tool_calls.get(call_id).cloned() else {
            return Err(ThreadError::InvalidInput(format!(
                "unknown tool call {call_id}"
            )));
        };
        let message_id = self.next_message_id();
        let message = tool_result_message(
            message_id,
            &self.inner.id,
            &record.tool_name,
            call_id,
            &content,
            is_error,
            self.now,
        );
        self.append_message(message)
    }

    /// Emit a failed terminal event for a started tool call without appending
    /// the result message yet (used for deterministic extension ordering).
    pub fn fail_tool_event(
        &mut self,
        call_id: &ToolCallId,
        error: ErrorInfo,
    ) -> Result<(), ThreadError> {
        self.fail_tool_event_only(call_id, error)
    }

    /// Append the error result message and checkpoint for an already-failed tool.
    pub fn finish_failed_tool(
        &mut self,
        call_id: &ToolCallId,
        content: &str,
    ) -> Result<(), ThreadError> {
        self.append_tool_result_message(call_id, content.to_owned(), true)?;
        let _ = self.finish_step_after_tool(call_id);
        Ok(())
    }

    /// Complete a started tool call, emitting the terminal event, result
    /// message, and optional Step checkpoint in one batch.
    pub fn complete_tool_call(
        &mut self,
        outcome: ToolOutcomeInput,
    ) -> Result<Option<u64>, ThreadError> {
        let Some(record) = self.state.tool_calls.get(&outcome.call_id).cloned() else {
            return Err(ThreadError::InvalidInput(format!(
                "unknown tool call {}",
                outcome.call_id
            )));
        };
        if record.status != ToolCallStatus::Started {
            return Ok(None);
        }
        let status_is_error = outcome.status == ToolCompletedStatusPayload::Error;
        let error = if status_is_error {
            outcome.error.clone()
        } else {
            None
        };
        if status_is_error && error.is_none() {
            return Err(ThreadError::InvalidInput(
                "tool error completion requires error details".to_owned(),
            ));
        }
        if let Some(record) = self.state.tool_calls.get_mut(&outcome.call_id) {
            record.status = ToolCallStatus::Completed;
            record.result = outcome.result.clone();
            record.error = error.clone();
            record.finished_at = Some(self.now);
        }
        let payload = EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
            call_id: outcome.call_id.to_string(),
            status: outcome.status,
            result: outcome.result.clone().map(value_to_json),
            error: error.as_ref().map(error_to_payload),
            duration_ms: outcome.duration_ms,
        });
        self.emit_event(payload);
        let message_id = self.next_message_id();
        let message = tool_result_message(
            message_id,
            &self.inner.id,
            &record.tool_name,
            &outcome.call_id,
            &outcome.content,
            status_is_error,
            self.now,
        );
        self.append_message(message)?;
        if outcome.auto_checkpoint {
            Ok(self.finish_step_after_tool(&outcome.call_id))
        } else {
            Ok(None)
        }
    }

    /// Fail a started tool call with an execution/cancellation error.
    pub fn fail_tool_call(
        &mut self,
        call_id: &ToolCallId,
        error: ErrorInfo,
        content: String,
        duration_ms: u64,
        auto_checkpoint: bool,
    ) -> Result<Option<u64>, ThreadError> {
        let Some(record) = self.state.tool_calls.get(call_id).cloned() else {
            return Ok(None);
        };
        if record.status != ToolCallStatus::Started {
            return Ok(None);
        }
        if let Some(record) = self.state.tool_calls.get_mut(call_id) {
            record.status = ToolCallStatus::Failed;
            record.error = Some(error.clone());
            record.finished_at = Some(self.now);
        }
        let payload = EventPayload::ToolCallFailed(ToolCallFailedPayload {
            call_id: call_id.to_string(),
            error: error_to_payload(&error),
        });
        self.emit_event(payload);
        let message_id = self.next_message_id();
        let message = tool_result_message(
            message_id,
            &self.inner.id,
            &record.tool_name,
            call_id,
            &content,
            true,
            self.now,
        );
        self.append_message(message)?;
        let _ = duration_ms;
        if auto_checkpoint {
            Ok(self.finish_step_after_tool(call_id))
        } else {
            Ok(None)
        }
    }

    fn finish_step_after_tool(&mut self, call_id: &ToolCallId) -> Option<u64> {
        let step = self.state.step.as_mut()?;
        step.pending.remove(call_id);
        if !step.pending.is_empty() {
            return None;
        }
        let step = self.state.step.take().expect("step checked above");
        let payload = EventPayload::StepCheckpointed(StepCheckpointPayload {
            turn_id: step.turn_id.to_string(),
            reply_message_id: step.reply_message_id.to_string(),
            consumed_message_ids: step
                .consumed_message_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
        });
        Some(self.emit_event(payload))
    }

    /// Emit a Step checkpoint for the current Step if present.
    pub fn emit_current_step_checkpoint(&mut self) -> Option<u64> {
        let step = self.state.step.take()?;
        let payload = EventPayload::StepCheckpointed(StepCheckpointPayload {
            turn_id: step.turn_id.to_string(),
            reply_message_id: step.reply_message_id.to_string(),
            consumed_message_ids: step
                .consumed_message_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
        });
        Some(self.emit_event(payload))
    }

    /// Schedule a post-publish action on the Thread lane worker.
    pub fn push_post_action(&mut self, action: Box<dyn FnOnce() + Send + 'static>) {
        self.post_actions.push(action);
    }

    /// Ask the scheduler to finish one tool call for this Thread.
    pub fn scheduler_finish_tool_call(&self, call_id: &ToolCallId, now_ms: u64) {
        let _ = self
            .inner
            .deps
            .scheduler
            .finish_tool_call(FinishToolCallCommand {
                thread_id: self.inner.id.clone(),
                call_id: call_id.to_string(),
                now_ms,
            });
    }

    /// Ask the scheduler to begin a direct parent/child wait edge.
    pub fn scheduler_begin_child_wait(
        &self,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<agos_scheduler::WaitRegistration, ThreadError> {
        self.inner
            .deps
            .scheduler
            .begin_child_wait(agos_scheduler::BeginChildWaitCommand {
                parent_id: self.inner.id.clone(),
                child_id: child_id.clone(),
                call_id: call_id.to_owned(),
            })
            .map_err(map_scheduler)
    }

    /// Ask the scheduler to remove one child wait call reference.
    pub fn scheduler_end_child_wait(
        &self,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<agos_scheduler::WaitChangeOutcome, ThreadError> {
        self.inner
            .deps
            .scheduler
            .end_child_wait(agos_scheduler::EndChildWaitCommand {
                parent_id: self.inner.id.clone(),
                child_id: child_id.clone(),
                call_id: call_id.to_owned(),
            })
            .map_err(map_scheduler)
    }

    /// Ask the scheduler to remove one child wait reference due to timeout.
    pub fn scheduler_timeout_child_wait(
        &self,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<agos_scheduler::WaitChangeOutcome, ThreadError> {
        self.inner
            .deps
            .scheduler
            .timeout_child_wait(agos_scheduler::EndChildWaitCommand {
                parent_id: self.inner.id.clone(),
                child_id: child_id.clone(),
                call_id: call_id.to_owned(),
            })
            .map_err(map_scheduler)
    }

    /// Ask the scheduler to remove one foreground backgrounded tool wait reference.
    pub fn scheduler_background_foreground_tool(
        &self,
        call_id: &str,
    ) -> Result<agos_scheduler::BackgroundOutcome, ThreadError> {
        self.inner
            .deps
            .scheduler
            .background_foreground_tool(agos_scheduler::BackgroundForegroundToolCommand {
                parent_id: self.inner.id.clone(),
                call_id: call_id.to_owned(),
            })
            .map_err(map_scheduler)
    }

    /// Ask the scheduler to notify a child turn reached terminal state.
    pub fn scheduler_notify_child_turn_finished(
        &self,
    ) -> Result<agos_scheduler::WaitChangeOutcome, ThreadError> {
        self.inner
            .deps
            .scheduler
            .notify_child_turn_finished(agos_scheduler::ChildTurnFinishedCommand {
                child_id: self.inner.id.clone(),
            })
            .map_err(map_scheduler)
    }
}

/// Outcome of a transaction-level inbox enqueue.
#[derive(Debug, Clone)]
pub struct TxInboxOutcome {
    /// Message representation returned to callers.
    pub message: Message,
    /// Normalized inbox item.
    pub item: InboxItem,
    /// Whether an existing item/message was returned.
    pub deduplicated: bool,
    /// Whether an event was emitted.
    pub emitted: bool,
}

impl ThreadInner {
    fn submit_async(self: &Arc<Self>, job: LaneJob) {
        if self.shutdown.load(Ordering::SeqCst) {
            return;
        }
        self.lane
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(job);
        self.schedule_drain();
    }

    fn schedule_drain(self: &Arc<Self>) {
        if self.draining.swap(true, Ordering::SeqCst) {
            return;
        }
        let inner = Arc::clone(self);
        let id = self.id.clone();
        self.deps.executor.spawn(
            format!("agos-lane-{id}"),
            Box::new(move || drain_lane(inner)),
        );
    }

    fn commit<R, F>(self: &Arc<Self>, f: F) -> Result<R, ThreadError>
    where
        F: FnOnce(&mut ThreadTxn<'_>) -> Result<R, ThreadError>,
    {
        Ok(self.commit_tracked(f)?.0)
    }

    fn commit_tracked<R, F>(self: &Arc<Self>, f: F) -> Result<(R, Vec<EventEnvelope>), ThreadError>
    where
        F: FnOnce(&mut ThreadTxn<'_>) -> Result<R, ThreadError>,
    {
        self.commit_tracked_inner(f, false)
    }

    fn commit_tracked_inner<R, F>(
        self: &Arc<Self>,
        f: F,
        allow_terminal_upgrade: bool,
    ) -> Result<(R, Vec<EventEnvelope>), ThreadError>
    where
        F: FnOnce(&mut ThreadTxn<'_>) -> Result<R, ThreadError>,
    {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let state = &mut *guard;
        let initial_status = state.status;
        let mut txn = ThreadTxn::new(self, state);
        let result = f(&mut txn)?;
        if initial_status != ThreadStatus::Active
            && !allow_terminal_upgrade
            && !txn.events.is_empty()
        {
            return Err(ThreadError::Conflict(format!(
                "thread {} is {}",
                self.id,
                initial_status.as_str()
            )));
        }
        let events = txn
            .events
            .drain(..)
            .map(|(thread_seq, payload, copied_from)| EventEnvelope {
                thread_seq,
                kind: payload.kind(),
                bot_id: self.bot_id.clone(),
                thread_id: Some(self.id.clone()),
                payload,
                created_at: txn.now,
                copied_from,
            })
            .collect::<Vec<_>>();
        for event in &events {
            if event.kind.is_durable() {
                txn.state.history_events.push(event.clone());
            }
        }
        let post_actions = std::mem::take(&mut txn.post_actions);
        drop(guard);
        if !events.is_empty() {
            let batch = ThreadEventBatch {
                thread_id: self.id.clone(),
                events: events.clone(),
            };
            self.subscribers.publish(&batch);
        }
        for action in post_actions {
            if catch_unwind(AssertUnwindSafe(action)).is_err() {
                // Post-publish extension hooks are isolated from the lane.
            }
        }
        Ok((result, events))
    }

    fn activate_thread(
        self: &Arc<Self>,
        force_steer: bool,
        fixed_trigger: Option<MessageId>,
    ) -> Result<bool, ThreadError> {
        let id = self.id.clone();
        self.commit(|tx| {
            if tx.state.status != ThreadStatus::Active {
                return Ok(false);
            }
            let has_work = if force_steer {
                tx.state
                    .pending_inbox
                    .iter()
                    .any(|item| item.delivery == DeliveryMode::Steer)
            } else {
                !tx.state.pending_waking().is_empty()
            };
            if !has_work {
                return Ok(false);
            }
            if force_steer {
                tx.state.interrupted_suspended = false;
            }
            let phase = tx
                .inner
                .deps
                .scheduler
                .phase(&id)
                .ok_or_else(|| ThreadError::Unavailable(format!("unknown thread {id}")))?;
            if phase != ThreadPhase::Blocked {
                return Ok(false);
            }
            let placeholder = tx
                .state
                .pending_inbox
                .iter()
                .rev()
                .find(|item| item.wake)
                .or_else(|| tx.state.pending_inbox.last())
                .map(|item| item.id.clone())
                .expect("pending inbox non-empty");
            let was_fixed = fixed_trigger.is_some() || tx.state.recovery_fixed_trigger.is_some();
            let trigger = fixed_trigger
                .clone()
                .or_else(|| tx.state.recovery_fixed_trigger.clone())
                .unwrap_or(placeholder);
            let turn_id = tx.inner.deps.ids.next_turn_id();
            let reply_message_id = tx.inner.deps.ids.next_message_id();
            let meta = TurnMeta {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger,
                reply_message_id,
                consumed_message_ids: Vec::new(),
                delivery: DeliveryKind::Initial,
                fixed_trigger: was_fixed,
                prepared: false,
                model_requested: false,
                block_started: false,
                context_contributions: Vec::new(),
            };
            let now_ms = tx.now.as_unix_millis();
            let request = TurnRequest {
                turn_id: turn_id.clone(),
                driver: tx.inner.deps.driver.driver_name().to_owned(),
                model: tx.inner.deps.driver.model_name().to_owned(),
            };
            match tx.inner.deps.scheduler.enqueue_turn(EnqueueTurnCommand {
                thread_id: id.clone(),
                turn: request,
                now_ms,
            }) {
                Ok(_) => {}
                Err(SchedulerError::QuotaExceeded { max_queued_turns }) => {
                    return Err(ThreadError::QuotaExceeded { max_queued_turns });
                }
                Err(error) => return Err(map_scheduler(error)),
            }
            tx.state.turns.insert(turn_id, meta);
            tx.state.recovery_fixed_trigger = None;
            Ok(true)
        })
    }

    fn maybe_activate(self: &Arc<Self>) {
        let _ = self.activate_thread(false, None);
    }
}

impl Thread {
    /// Construct an active Thread state container without publishing creation.
    pub fn new(thread: agos_domain::Thread, deps: ThreadDeps) -> Arc<Self> {
        let bot_id = thread.bot_id().clone();
        let id = thread.id().clone();
        let ids = deps.ids.clone();
        let executor = deps.executor.clone();
        let state = ThreadState::new(bot_id.clone(), thread);
        Arc::new(Self {
            inner: Arc::new(ThreadInner {
                id,
                bot_id,
                deps,
                state: Mutex::new(state),
                subscribers: SubscriberRegistry::new(executor, ids),
                lane: Mutex::new(VecDeque::new()),
                draining: AtomicBool::new(false),
                shutdown: AtomicBool::new(false),
            }),
        })
    }

    /// Restore a Thread from storage-owned records without running work.
    pub fn restore(input: ThreadRestoreInput, deps: ThreadDeps) -> Result<Arc<Self>, ThreadError> {
        let bot_id = input.thread.bot_id().clone();
        let id = input.thread.id().clone();
        let ids = deps.ids.clone();
        let executor = deps.executor.clone();
        let mut state = ThreadState::new(bot_id.clone(), input.thread);
        state.messages = input.messages;
        state.history_events = input.events;
        state.created_published = !state.history_events.is_empty();
        state.next_thread_seq = state
            .history_events
            .iter()
            .map(|event| event.thread_seq)
            .max()
            .unwrap_or(0);
        state.message_first_seqs = input.message_first_seqs;
        state.pending_inbox = input.pending_inbox;
        for item in &mut state.pending_inbox {
            item.dedup_key = effective_dedup(&item.dedup_key, &item.id);
        }
        for record in input.tool_calls {
            state.tool_start_order.push(record.call_id.clone());
            state.tool_calls.insert(record.call_id.clone(), record);
        }
        state.restore_turns = input.turns;
        state.restore_checkpoints = input.checkpoints;
        state.resume_counts = input.resume_counts;
        state.resume_max_seqs = input.resume_max_seqs;
        state.latest_interrupt_seq = input.latest_interrupt_seq;
        state.interrupted_suspended = input.interrupted_suspended;
        state.steer_changed = input.steer_changed_inbox_ids.into_iter().collect();
        for turn in &state.restore_turns {
            state
                .consumed_message_ids
                .insert(turn.trigger_message_id.clone());
            for id in &turn.message_ids {
                state.consumed_message_ids.insert(id.clone());
            }
        }
        for checkpoint in &state.restore_checkpoints {
            for id in &checkpoint.consumed_message_ids {
                state.consumed_message_ids.insert(id.clone());
            }
        }
        state.terminal_error = input.terminal_error.map(|error| TerminalErrorState {
            error: error.error,
            target_message_id: error.target_message_id,
        });
        Ok(Arc::new(Self {
            inner: Arc::new(ThreadInner {
                id,
                bot_id,
                deps,
                state: Mutex::new(state),
                subscribers: SubscriberRegistry::new(executor, ids),
                lane: Mutex::new(VecDeque::new()),
                draining: AtomicBool::new(false),
                shutdown: AtomicBool::new(false),
            }),
        }))
    }

    fn call<R, F>(&self, job: F) -> Result<R, ThreadError>
    where
        F: FnOnce(&Arc<ThreadInner>) -> R + Send + 'static,
        R: Send + 'static,
    {
        let (tx, rx) = mpsc::sync_channel(1);
        let inner = Arc::clone(&self.inner);
        inner.submit_async(Box::new(move |inner| {
            let result = job(inner);
            let _ = tx.send(result);
        }));
        rx.recv()
            .map_err(|_| ThreadError::Unavailable(format!("thread {} lane stopped", self.inner.id)))
    }

    fn submit_async<F>(&self, job: F)
    where
        F: FnOnce(&Arc<ThreadInner>) + Send + 'static,
    {
        self.inner.submit_async(Box::new(job));
    }

    /// Thread identifier.
    pub fn id(&self) -> &ThreadId {
        &self.inner.id
    }

    /// Owning Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.inner.bot_id
    }

    /// Current lifecycle status (lane-serialized).
    pub fn status(&self) -> ThreadStatus {
        self.call(|inner| {
            inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .status
        })
        .unwrap_or(ThreadStatus::Deleted)
    }

    /// Current Thread entity (lane-serialized).
    pub fn entity(&self) -> Result<agos_domain::Thread, ThreadError> {
        self.call(|inner| {
            inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entity
                .clone()
        })
    }

    /// Authoritative canonical history snapshot.
    pub fn history(&self) -> Result<Vec<Message>, ThreadError> {
        self.call(|inner| {
            inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .messages
                .clone()
        })
    }

    /// Pending durable inbox snapshot.
    pub fn inbox(&self) -> Result<Vec<InboxItem>, ThreadError> {
        self.call(|inner| {
            inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pending_inbox
                .clone()
        })
    }

    /// Authoritative Thread entity + history + pending inbox.
    pub fn view(&self) -> Result<ThreadView, ThreadError> {
        self.call(|inner| {
            let state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
            ThreadView {
                thread: state.entity.clone(),
                messages: state.messages.clone(),
                inbox: state.pending_inbox.clone(),
            }
        })
    }

    /// All generic tool call records in start order.
    pub fn tool_calls(&self) -> Result<Vec<ToolCallRecord>, ThreadError> {
        self.call(|inner| {
            let state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
            state
                .tool_start_order
                .iter()
                .filter_map(|id| state.tool_calls.get(id).cloned())
                .collect()
        })
    }

    /// Subscribe a volatile subscriber to this Thread's live event stream.
    pub fn subscribe(
        &self,
        options: SubscribeOptions,
        subscriber: Arc<dyn ThreadSubscriber>,
    ) -> Result<SubscriptionHandle, ThreadError> {
        Ok(self
            .inner
            .subscribers
            .subscribe(options.queue_capacity, subscriber))
    }

    /// Disconnect all subscribers and prevent future lane submissions.
    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        self.inner.subscribers.disconnect_all();
    }

    /// Cancel one subscription and schedule its disconnect notification.
    pub fn unsubscribe(&self, subscription_id: &agos_domain::SubscriptionId) -> bool {
        self.inner.subscribers.unsubscribe(subscription_id)
    }

    /// Number of active subscribers (diagnostics/tests).
    pub fn active_subscription_count(&self) -> usize {
        self.inner.subscribers.active_count()
    }

    /// Degraded hook diagnostics recorded by this Thread (tests/diagnostics).
    pub fn hook_diagnostics(&self) -> Result<Vec<String>, ThreadError> {
        self.call(|inner| {
            inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .hook_diagnostics
                .clone()
        })
    }

    /// Publish the initial `thread.created` event once.
    pub fn publish_created(&self) -> Result<(), ThreadError> {
        self.call(|inner| {
            inner.commit(|tx| {
                if tx.state.created_published {
                    return Ok(());
                }
                tx.state.created_published = true;
                let payload = EventPayload::ThreadCreated(ThreadCreatedPayload {
                    title: tx.state.entity.title().map(str::to_owned),
                    parent_thread_id: tx.state.entity.parent_thread_id().map(ToString::to_string),
                    priority: tx.state.entity.priority(),
                });
                tx.emit_event(payload);
                Ok(())
            })
        })?
    }

    /// Execute a generic extension transaction in the Thread lane.
    pub fn commit<R, F>(&self, f: F) -> Result<R, ThreadError>
    where
        F: FnOnce(&mut ThreadTxn<'_>) -> Result<R, ThreadError> + Send + 'static,
        R: Send + 'static,
    {
        self.call(move |inner| {
            let status = inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .status;
            if status != ThreadStatus::Active {
                return Err(ThreadError::Conflict(format!(
                    "thread {} is {}",
                    inner.id,
                    status.as_str()
                )));
            }
            inner.commit(f)
        })?
    }

    /// Send a user Message into the durable inbox, optionally deferring wake scheduling.
    pub fn send_message(
        &self,
        input: SendInput,
        defer_schedule: bool,
    ) -> Result<EnqueueOutcome, ThreadError> {
        let id = self.inner.id.clone();
        let defer = defer_schedule;
        self.call(move |inner| -> Result<EnqueueOutcome, ThreadError> {
            let mut outcome =
                inner.commit(|tx| {
                    if tx.state.status != ThreadStatus::Active {
                        return Err(ThreadError::Conflict(format!(
                            "thread {} is {}",
                            tx.state.status.as_str(),
                            id
                        )));
                    }
                    for (index, block) in input.content.iter().enumerate() {
                        if !matches!(block, ContentBlock::Text { .. }) {
                            return Err(ThreadError::InvalidInput(format!(
                                "content block {index} is not a supported text block"
                            )));
                        }
                    }
                    let dedup_candidate = input.dedup_key.clone();
                    let existing = if let Some(dedup_key) = dedup_candidate.as_ref() {
                        tx.state
                            .pending_inbox
                            .iter()
                            .find(|item| effective_dedup(&item.dedup_key, &item.id) == *dedup_key)
                            .map(|item| {
                                (
                                    item.clone(),
                                    message_from_item(&tx.inner.id, item),
                                    item.deduplicated_placeholder(),
                                )
                            })
                            .or_else(|| {
                                tx.state
                                    .messages
                                    .iter()
                                    .find(|message| message.dedup_key() == dedup_key)
                                    .map(|message| {
                                        (
                                            inbox_item_from_message(
                                                &InboxItem::new(
                                                    message.id().clone(),
                                                    InboxItemType::User,
                                                    input.delivery,
                                                    input.wake,
                                                    input.source.clone(),
                                                    input.content.clone(),
                                                    message.dedup_key().to_owned(),
                                                    message.metadata().map(str::to_owned),
                                                    message.created_at(),
                                                ),
                                                message,
                                            ),
                                            message.clone(),
                                            true,
                                        )
                                    })
                            })
                    } else {
                        None
                    };
                    if let Some((existing_item, existing_message, _)) = existing {
                        return Ok(EnqueueOutcome {
                            message: existing_message,
                            item: existing_item,
                            deduplicated: true,
                            should_schedule: false,
                        });
                    }
                    let phase =
                        tx.inner.deps.scheduler.phase(&id).ok_or_else(|| {
                            ThreadError::Unavailable(format!("unknown thread {id}"))
                        })?;
                    let would_schedule = input.wake && phase == ThreadPhase::Blocked;
                    if would_schedule {
                        let max_queued = tx.inner.deps.scheduler.max_queued_turns();
                        let now_ms = tx.now.as_unix_millis();
                        let metrics = tx
                            .inner
                            .deps
                            .scheduler
                            .metrics_snapshot(MetricsSnapshotCommand { now_ms });
                        let waiting = metrics.queues.ready + metrics.queues.queued_for_slot;
                        if waiting >= max_queued {
                            tx.inner.deps.scheduler.record_admission_rejected();
                            return Err(ThreadError::QuotaExceeded {
                                max_queued_turns: max_queued,
                            });
                        }
                    }
                    let message_id = tx.inner.deps.ids.next_message_id();
                    let dedup_key = input
                        .dedup_key
                        .clone()
                        .unwrap_or_else(|| message_id.to_string());
                    let item = InboxItem::new(
                        message_id,
                        InboxItemType::User,
                        input.delivery,
                        input.wake,
                        input.source,
                        input.content,
                        dedup_key,
                        None,
                        tx.now,
                    );
                    let outcome = tx.enqueue_inbox(item)?;
                    Ok(EnqueueOutcome {
                        should_schedule: would_schedule && !outcome.deduplicated,
                        message: outcome.message,
                        item: outcome.item,
                        deduplicated: outcome.deduplicated,
                    })
                })?;
            if outcome.should_schedule && !defer {
                inner.activate_thread(false, None)?;
                outcome.should_schedule = false;
            }
            Ok(outcome)
        })?
    }

    /// Schedule pending waking work after a deferred send response is queued.
    pub fn schedule_pending_after_send(&self) -> Result<(), ThreadError> {
        self.call(|inner| inner.activate_thread(false, None).map(|_| ()))?
    }

    /// Enqueue a durable synthetic/extension inbox item.
    pub fn enqueue_inbox(
        &self,
        item: InboxItem,
        defer_schedule: bool,
    ) -> Result<EnqueueOutcome, ThreadError> {
        let id = self.inner.id.clone();
        self.call(move |inner| {
            let phase = {
                let state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.status != ThreadStatus::Active {
                    return Err(ThreadError::Conflict(format!(
                        "thread {} is {}",
                        id,
                        state.status.as_str()
                    )));
                }
                inner
                    .deps
                    .scheduler
                    .phase(&id)
                    .ok_or_else(|| ThreadError::Unavailable(format!("unknown thread {id}")))?
            };
            let would_schedule = item.wake && phase == ThreadPhase::Blocked;
            let outcome = inner.commit(|tx| tx.enqueue_inbox(item))?;
            let should_schedule = would_schedule && !outcome.deduplicated && !defer_schedule;
            if should_schedule {
                inner.activate_thread(false, None)?;
            }
            Ok(EnqueueOutcome {
                message: outcome.message,
                item: outcome.item,
                deduplicated: outcome.deduplicated,
                should_schedule: false,
            })
        })?
    }

    /// Cancel a pending inbox item as a user control operation.
    pub fn cancel_inbox(&self, inbox_id: &MessageId) -> Result<(), ThreadError> {
        let inbox_id = inbox_id.clone();
        self.call(move |inner| {
            inner.commit(|tx| {
                if tx.state.status != ThreadStatus::Active {
                    return Err(ThreadError::InboxConflict(format!(
                        "thread {} is {}",
                        tx.state.entity.id(),
                        tx.state.status.as_str()
                    )));
                }
                tx.cancel_pending_inbox(&inbox_id, InboxCancelReasonPayload::User)
            })
        })?
    }

    /// Change a pending inbox item to `delivery=steer` and trigger wake.
    pub fn steer_inbox(&self, inbox_id: &MessageId) -> Result<(), ThreadError> {
        let inbox_id = inbox_id.clone();
        self.call(move |inner| {
            inner.commit(|tx| {
                if tx.state.status != ThreadStatus::Active {
                    return Err(ThreadError::InboxConflict(format!(
                        "thread {} is {}",
                        tx.state.entity.id(),
                        tx.state.status.as_str()
                    )));
                }
                tx.change_inbox_delivery(&inbox_id, DeliveryMode::Steer)
            })?;
            inner.activate_thread(true, None)?;
            Ok(())
        })?
    }

    /// Change a pending inbox item to `delivery=queue` without waking.
    pub fn queue_inbox(&self, inbox_id: &MessageId) -> Result<(), ThreadError> {
        let inbox_id = inbox_id.clone();
        self.call(move |inner| {
            inner.commit(|tx| {
                if tx.state.status != ThreadStatus::Active {
                    return Err(ThreadError::InboxConflict(format!(
                        "thread {} is {}",
                        tx.state.entity.id(),
                        tx.state.status.as_str()
                    )));
                }
                tx.change_inbox_delivery(&inbox_id, DeliveryMode::Queue)
            })
        })?
    }

    /// Commit a completed tool result in the lane and report it to the scheduler.
    pub fn on_tool_result(&self, outcome: ToolOutcomeInput) -> Result<(), ThreadError> {
        let call_id = outcome.call_id.clone();
        self.call(move |inner| {
            let now_ms = inner.deps.clock.now().as_unix_millis();
            inner.commit(|tx| {
                if tx.state.status != ThreadStatus::Active {
                    return Ok(());
                }
                if !tx.state.tool_calls.contains_key(&call_id) {
                    return Ok(());
                }
                let record = tx.state.tool_calls.get(&call_id).cloned();
                if !record
                    .as_ref()
                    .is_some_and(|record| record.status == ToolCallStatus::Started)
                {
                    return Ok(());
                }
                let auto = outcome.auto_checkpoint;
                tx.complete_tool_call(outcome)?;
                let _ = auto;
                tx.scheduler_finish_tool_call(&call_id, now_ms);
                Ok(())
            })
        })?
    }

    /// Commit a failed/cancelled tool call in the lane and report it to the scheduler.
    pub fn on_tool_failure(
        &self,
        call_id: ToolCallId,
        error: ErrorInfo,
        content: String,
        duration_ms: u64,
        auto_checkpoint: bool,
    ) -> Result<(), ThreadError> {
        self.call(move |inner| {
            let now_ms = inner.deps.clock.now().as_unix_millis();
            inner.commit(|tx| {
                if tx.state.status != ThreadStatus::Active {
                    return Ok(());
                }
                if !tx
                    .state
                    .tool_calls
                    .get(&call_id)
                    .is_some_and(|record| record.status == ToolCallStatus::Started)
                {
                    return Ok(());
                }
                tx.fail_tool_call(&call_id, error, content, duration_ms, auto_checkpoint)?;
                tx.scheduler_finish_tool_call(&call_id, now_ms);
                Ok(())
            })
        })?
    }

    /// Register a parent->direct-child dependency wait edge through SchedulerApi.
    pub fn add_dependency_wait(
        &self,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<agos_scheduler::WaitRegistration, ThreadError> {
        let child_id = child_id.clone();
        let call_id = call_id.to_owned();
        self.call(move |inner| {
            inner.commit(|tx| tx.scheduler_begin_child_wait(&child_id, &call_id))
        })?
    }

    /// Remove one dependency wait call reference.
    pub fn remove_dependency_wait(
        &self,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<agos_scheduler::WaitChangeOutcome, ThreadError> {
        let child_id = child_id.clone();
        let call_id = call_id.to_owned();
        self.call(move |inner| inner.commit(|tx| tx.scheduler_end_child_wait(&child_id, &call_id)))?
    }

    /// Remove one dependency wait reference due to explicit wait timeout.
    pub fn timeout_dependency_wait(
        &self,
        child_id: &ThreadId,
        call_id: &str,
    ) -> Result<agos_scheduler::WaitChangeOutcome, ThreadError> {
        let child_id = child_id.clone();
        let call_id = call_id.to_owned();
        self.call(move |inner| {
            inner.commit(|tx| tx.scheduler_timeout_child_wait(&child_id, &call_id))
        })?
    }

    /// Notify the scheduler that one or more tool calls reached terminal state.
    pub fn finish_scheduler_tool_calls(
        &self,
        call_ids: Vec<ToolCallId>,
    ) -> Result<(), ThreadError> {
        self.call(move |inner| {
            let now_ms = inner.deps.clock.now().as_unix_millis();
            for call_id in &call_ids {
                let _ = inner
                    .deps
                    .scheduler
                    .finish_tool_call(FinishToolCallCommand {
                        thread_id: inner.id.clone(),
                        call_id: call_id.to_string(),
                        now_ms,
                    });
            }
            Ok(())
        })?
    }

    /// Cancel all model cancellation tokens (used during kernel shutdown).
    pub fn cancel_active_model_tokens(&self) {
        if let Ok(state) = self.inner.state.lock() {
            for lease in state.model_leases.values() {
                lease.cancellation.cancel();
            }
        }
    }

    /// Submit a scheduler dispatch directive to the Thread lane.
    pub fn on_model_dispatched(&self, request_id: RequestId, turn_id: TurnId) {
        self.submit_async(move |inner| {
            let _ = inner.handle_model_dispatch(request_id, &turn_id);
        });
    }

    /// Deliver one model stream text fragment to the Thread lane.
    pub fn on_model_stream_text(&self, request_id: RequestId, turn_id: TurnId, delta: String) {
        self.submit_async(move |inner| {
            let _ = inner.commit(|tx| {
                let reply = {
                    let Some(meta) = tx.state.turns.get_mut(&turn_id) else {
                        return Ok(());
                    };
                    if !meta.block_started {
                        meta.block_started = true;
                        let reply = meta.reply_message_id.to_string();
                        let payload = EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
                            turn_id: turn_id.to_string(),
                            reply_message_id: reply.clone(),
                            block_index: 0,
                            block_type: "text".to_owned(),
                        });
                        tx.emit_event(payload);
                        reply
                    } else {
                        meta.reply_message_id.to_string()
                    }
                };
                let payload = EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                    turn_id: turn_id.to_string(),
                    reply_message_id: reply,
                    block_index: 0,
                    delta,
                });
                tx.emit_event(payload);
                let _ = request_id;
                Ok(())
            });
        });
    }

    /// Deliver a final model response/error/worker exit to the Thread lane.
    fn submit_model_outcome(&self, outcome: ModelWorkerOutcome) {
        self.submit_async(move |inner| {
            let _ = inner.handle_model_outcome(outcome);
        });
    }

    /// Interrupt this Thread's active execution locally.
    pub fn interrupt(&self) -> Result<bool, ThreadError> {
        let id = self.inner.id.clone();
        self.call(move |inner| {
            let affected = inner.commit(|tx| {
                if tx.state.status != ThreadStatus::Active {
                    return Ok(false);
                }
                let mut has_work = !tx.state.started_tool_calls_list().is_empty()
                    || !tx.state.open_model_turns().is_empty()
                    || tx.state.step.is_some()
                    || !tx.state.pending_waking().is_empty()
                    || tx.state.has_unconsumed_delivered_trigger();
                if !has_work {
                    let hooks = tx
                        .inner
                        .deps
                        .hooks
                        .read()
                        .unwrap_or_else(PoisonError::into_inner);
                    for hook in hooks.lifecycle_hooks() {
                        if catch_unwind(AssertUnwindSafe(|| {
                            hook.has_active_extension_work(&id, tx.inner.deps.host.as_ref())
                        }))
                        .unwrap_or(false)
                        {
                            has_work = true;
                            break;
                        }
                    }
                }
                if !has_work {
                    return Ok(false);
                }
                close_thread_work(tx, true)?;
                let payload = EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                    reason: "user".to_owned(),
                });
                tx.emit_event(payload);
                tx.state.latest_interrupt_seq = Some(tx.state.next_thread_seq);
                tx.state.interrupted_suspended = true;
                tx.state.turns.clear();
                tx.state.step = None;
                tx.state.recovery_fixed_trigger = None;
                let _ = tx
                    .inner
                    .deps
                    .scheduler
                    .interrupt(agos_scheduler::InterruptCommand {
                        thread_id: id.clone(),
                    });
                let hooks = tx
                    .inner
                    .deps
                    .hooks
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                let ctx = LifecycleEventContext {
                    bot_id: tx.inner.bot_id.clone(),
                    thread_id: id.clone(),
                    affected: true,
                };
                for hook in hooks.lifecycle_hooks() {
                    if catch_unwind(AssertUnwindSafe(|| {
                        hook.on_interrupt(&ctx, tx.inner.deps.host.as_ref())
                    }))
                    .is_err()
                    {
                        tx.state
                            .hook_diagnostics
                            .push("lifecycle.on_interrupt panicked; ignored".to_owned());
                    }
                }
                Ok(true)
            })?;
            Ok(affected)
        })?
    }

    /// Resume a suspended Thread only if steer input is pending.
    pub fn resume_steer(&self) -> Result<bool, ThreadError> {
        self.call(|inner| inner.activate_thread(true, None))?
    }

    /// Convert foreground backgroundable tools to background Jobs.
    pub fn background(&self) -> Result<BackgroundOutcome, ThreadError> {
        let id = self.inner.id.clone();
        self.call(move |inner| {
            let started_calls = {
                let state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.status != ThreadStatus::Active {
                    return Ok(BackgroundOutcome::default());
                }
                state
                    .tool_start_order
                    .iter()
                    .filter_map(|id| state.tool_calls.get(id).cloned())
                    .filter(|record| record.status == ToolCallStatus::Started)
                    .collect::<Vec<_>>()
            };
            let hooks = inner
                .deps
                .hooks
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let mut plans = Vec::new();
            for hook in hooks.tool_hooks() {
                let context = BackgroundPlanContext {
                    bot_id: inner.bot_id.clone(),
                    thread_id: id.clone(),
                    started_calls: started_calls.clone(),
                };
                if let Ok(mut returned) = catch_unwind(AssertUnwindSafe(|| {
                    hook.plan_background(&context, inner.deps.host.as_ref())
                })) {
                    plans.append(&mut returned);
                }
            }
            if plans.is_empty() {
                return Ok(BackgroundOutcome::default());
            }
            let now_ms = inner.deps.clock.now().as_unix_millis();
            let call_ids: Vec<ToolCallId> = plans.iter().map(|plan| plan.call_id.clone()).collect();
            let (outcome, events) = inner.commit_tracked(|tx| {
                let mut ids = Vec::new();
                for plan in plans {
                    tx.emit_event(plan.extension_event);
                    let record = tx.state.tool_calls.get(&plan.call_id).cloned();
                    let duration_ms = record.as_ref().map_or(0, |record| {
                        now_ms.saturating_sub(record.started_at.as_unix_millis())
                    });
                    tx.complete_tool_call(ToolOutcomeInput {
                        call_id: plan.call_id.clone(),
                        status: ToolCompletedStatusPayload::Ok,
                        result: Some(plan.result),
                        error: None,
                        content: plan.content,
                        duration_ms,
                        auto_checkpoint: false,
                    })?;
                    for spec in plan.inbox_items {
                        tx.enqueue_inbox(spec.item)?;
                    }
                    ids.push(plan.call_id);
                }
                tx.emit_current_step_checkpoint();
                Ok(ids)
            })?;
            for call_id in &call_ids {
                let _ = inner.deps.scheduler.background_foreground_tool(
                    agos_scheduler::BackgroundForegroundToolCommand {
                        parent_id: id.clone(),
                        call_id: call_id.to_string(),
                    },
                );
                let _ = inner
                    .deps
                    .scheduler
                    .finish_tool_call(FinishToolCallCommand {
                        thread_id: id.clone(),
                        call_id: call_id.to_string(),
                        now_ms,
                    });
            }
            let _ = call_ids;
            inner.maybe_activate();
            Ok(BackgroundOutcome {
                backgrounded_tool_call_ids: outcome,
                events,
            })
        })?
    }

    /// Terminate or delete this Thread's local state and emit its deterministic close batch.
    pub fn close(
        &self,
        operation: CloseOperation,
        cause: TombstoneCausePayload,
        reason: Option<String>,
    ) -> Result<CloseOutcome, ThreadError> {
        let id = self.inner.id.clone();
        self.call(move |inner| {
            let now_ms = inner.deps.clock.now().as_unix_millis();
            let (result, events) = inner.commit_tracked_inner(
                |tx| {
                    let mut affected = false;
                    match operation {
                        CloseOperation::Terminate => {
                            if tx.state.status == ThreadStatus::Active {
                                affected = true;
                                close_thread_work(tx, false)?;
                                let mut cancelled = collect_cancelled_open_turn_ids(tx);
                                cancelled.sort();
                                cancelled.dedup();
                                tx.state.status = ThreadStatus::Terminated;
                                tx.state.entity = tx
                                    .state
                                    .entity
                                    .clone()
                                    .with_status(ThreadStatus::Terminated);
                                let payload =
                                    EventPayload::ThreadTerminated(ThreadTombstonePayload {
                                        operation: TombstoneOperationPayload::Terminate,
                                        caused_by: cause.clone(),
                                        reason: reason.clone(),
                                        cancelled_open_turns: cancelled,
                                    });
                                tx.emit_event(payload);
                            }
                        }
                        CloseOperation::Delete => {
                            if tx.state.status != ThreadStatus::Deleted {
                                affected = true;
                                if tx.state.status == ThreadStatus::Active {
                                    close_thread_work(tx, false)?;
                                }
                                let mut cancelled = collect_cancelled_open_turn_ids(tx);
                                cancelled.sort();
                                cancelled.dedup();
                                tx.state.status = ThreadStatus::Deleted;
                                tx.state.entity =
                                    tx.state.entity.clone().with_status(ThreadStatus::Deleted);
                                let payload = EventPayload::ThreadDeleted(ThreadTombstonePayload {
                                    operation: TombstoneOperationPayload::Delete,
                                    caused_by: cause.clone(),
                                    reason: reason.clone(),
                                    cancelled_open_turns: cancelled,
                                });
                                tx.emit_event(payload);
                            }
                        }
                    }
                    if affected {
                        let scheduler_op = match operation {
                            CloseOperation::Terminate => LifecycleOperation::Terminate,
                            CloseOperation::Delete => LifecycleOperation::Delete,
                        };
                        let _ = tx
                            .inner
                            .deps
                            .scheduler
                            .apply_lifecycle(ApplyLifecycleCommand {
                                thread_id: id.clone(),
                                operation: scheduler_op,
                            });
                        tx.state.turns.clear();
                        tx.state.step = None;
                    }
                    let hooks = tx
                        .inner
                        .deps
                        .hooks
                        .read()
                        .unwrap_or_else(PoisonError::into_inner);
                    let ctx = LifecycleEventContext {
                        bot_id: tx.inner.bot_id.clone(),
                        thread_id: id.clone(),
                        affected,
                    };
                    for hook in hooks.lifecycle_hooks() {
                        let name = match operation {
                            CloseOperation::Terminate => "lifecycle.on_terminate",
                            CloseOperation::Delete => "lifecycle.on_delete",
                        };
                        if catch_unwind(AssertUnwindSafe(|| match operation {
                            CloseOperation::Terminate => {
                                hook.on_terminate(&ctx, tx.inner.deps.host.as_ref());
                            }
                            CloseOperation::Delete => {
                                hook.on_delete(&ctx, tx.inner.deps.host.as_ref());
                            }
                        }))
                        .is_err()
                        {
                            tx.state
                                .hook_diagnostics
                                .push(format!("{name} panicked; ignored"));
                        }
                    }
                    Ok(affected)
                },
                true,
            )?;
            let _ = now_ms;
            Ok(CloseOutcome {
                affected: result,
                events,
            })
        })?
    }

    /// Run restart recovery, publishing cleanup/resume events and returning runnable intent.
    pub fn recover(&self, input: RecoveryInput) -> Result<RecoveryOutcome, ThreadError> {
        self.call(move |inner| {
            let status = inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .status;
            if status != ThreadStatus::Active {
                return Ok(RecoveryOutcome::default());
            }
            inner.recover_thread(input)
        })?
    }

    /// Build a fork snapshot from this Thread's current determined state.
    pub fn fork_snapshot(&self) -> Result<ForkSnapshot, ThreadError> {
        self.call(|inner| {
            let state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
            let copyable = fork_copyable_events(&state.history_events);
            let boundary_seq = copyable.last().map(|event| event.thread_seq).unwrap_or(0);
            let referenced_background_jobs = referenced_jobs_from_events(&copyable);
            Ok(ForkSnapshot {
                bot_id: state.bot_id.clone(),
                entity: state.entity.clone(),
                boundary_seq,
                events: state.history_events.clone(),
                messages: state.messages.clone(),
                tool_calls: state
                    .tool_start_order
                    .iter()
                    .filter_map(|id| state.tool_calls.get(id).cloned())
                    .collect(),
                referenced_background_jobs,
            })
        })?
    }

    /// Populate a freshly created fork Thread from a source snapshot.
    ///
    /// Emits the complete deterministic fork sequence in one batch:
    /// `thread.created` -> copied source history events with `copied_from`
    /// -> tail cancellation/closure events -> `thread.forked` -> synthetic fork
    /// hint (`inbox.enqueued` + `inbox.delivered`). The source Thread is never
    /// mutated and copied history never enters this Thread's active tool/Job
    /// ledgers.
    pub fn populate_from_snapshot(
        &self,
        snapshot: ForkSnapshot,
    ) -> Result<ForkOutcome, ThreadError> {
        let fork_id = self.inner.id.clone();
        let source_id = snapshot.entity.id().clone();
        self.call(move |inner| {
            let (base, events) = inner.commit_tracked_inner(
                |tx| {
                    if tx.state.created_published {
                        return Err(ThreadError::Conflict(format!(
                            "thread {} was already initialized",
                            tx.inner.id
                        )));
                    }
                    tx.state.created_published = true;
                    let created = EventPayload::ThreadCreated(ThreadCreatedPayload {
                        title: tx.state.entity.title().map(str::to_owned),
                        parent_thread_id: Some(source_id.to_string()),
                        priority: tx.state.entity.priority(),
                    });
                    tx.emit_event(created);

                    let mut map = ForkIdMap::default();
                    let ids = tx.ids();
                    let copyable = fork_copyable_events(&snapshot.events);
                    let mut open_tool_calls: Vec<(u64, String, String)> = Vec::new();
                    let mut terminal_tool_calls: HashSet<String> = HashSet::new();
                    let mut requested_turns: Vec<ForkRequestedTurn> = Vec::new();
                    let mut responded_turns: HashSet<String> = HashSet::new();
                    let mut failed_turns: HashSet<String> = HashSet::new();
                    let mut checkpointed_turns: HashSet<String> = HashSet::new();
                    let mut copied_count = 0_u32;
                    let mut first_source_seq = None;
                    let mut last_source_seq = None;
                    for event in copyable {
                        let event_seq = event.thread_seq;
                        match &event.payload {
                            EventPayload::ToolCallStarted(p) => {
                                open_tool_calls.push((
                                    event_seq,
                                    p.call_id.clone(),
                                    p.tool_name.clone(),
                                ));
                            }
                            EventPayload::ToolCallCompleted(p) => {
                                terminal_tool_calls.insert(p.call_id.clone());
                            }
                            EventPayload::ToolCallFailed(p) => {
                                terminal_tool_calls.insert(p.call_id.clone());
                            }
                            EventPayload::ModelResponded(p) => {
                                responded_turns.insert(p.turn_id.clone());
                            }
                            EventPayload::ModelFailed(p) => {
                                failed_turns.insert(p.turn_id.clone());
                            }
                            EventPayload::StepCheckpointed(p) => {
                                checkpointed_turns.insert(p.turn_id.clone());
                            }
                            _ => {}
                        }
                        let source_turn_id = match &event.payload {
                            EventPayload::ModelRequested(p) => Some(p.turn_id.clone()),
                            _ => None,
                        };
                        let transformed = transform_fork_payload(&event.payload, &fork_id, &mut map, &ids)?;
                        if let EventPayload::ModelRequested(p) = &transformed {
                            requested_turns.push(ForkRequestedTurn {
                                seq: event_seq,
                                source_turn_id: source_turn_id.unwrap_or_default(),
                                mapped_turn_id: p.turn_id.clone(),
                                mapped_trigger_id: p.trigger_message_id.clone(),
                                mapped_reply_id: p.reply_message_id.clone(),
                                mapped_message_ids: p.message_ids.clone(),
                            });
                        }
                        if let EventPayload::ModelFailed(p) = &transformed {
                            tx.state.terminal_error = Some(TerminalErrorState {
                                error: ErrorInfo::non_retryable(
                                    p.error.agos_code.clone(),
                                    p.error.message.clone(),
                                ),
                                target_message_id: None,
                            });
                        }
                        let message_to_append = fork_event_message(&transformed)?;
                        let seq = tx.emit_event_with_copied(
                            transformed,
                            Some(CopiedFrom {
                                source_thread_id: source_id.clone(),
                                source_seq: event_seq,
                            }),
                        );
                        if let Some(message) = message_to_append {
                            apply_restored_event_state(tx, message, seq);
                        }
                        copied_count = copied_count.saturating_add(1);
                        first_source_seq.get_or_insert(event_seq);
                        last_source_seq = Some(event_seq);
                    }

                    // Tail cancellation of copied open tools in source order.
                    let mut open_tools: Vec<(u64, String, String)> = open_tool_calls
                        .into_iter()
                        .filter(|(_, call_id, _)| !terminal_tool_calls.contains(call_id))
                        .collect();
                    open_tools.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                    for (_, call_id, tool_name) in open_tools {
                        let error = ErrorInfo::non_retryable(
                            "cancelled",
                            "Tool call cancelled during fork",
                        );
                        tx.emit_event(EventPayload::ToolCallFailed(ToolCallFailedPayload {
                            call_id: call_id.clone(),
                            error: error_to_payload(&error),
                        }));
                        let message_id = tx.next_message_id();
                        let parsed_call = ToolCallId::parse(&call_id)
                            .map_err(|error| ThreadError::InvalidInput(error.to_string()))?;
                        let result_message = tool_result_message(
                            message_id,
                            &fork_id,
                            &tool_name,
                            &parsed_call,
                            "Tool call cancelled",
                            true,
                            tx.now,
                        );
                        let payload =
                            EventPayload::MessageAppended(message_to_payload(&result_message)?);
                        let seq = tx.emit_event(payload);
                        apply_restored_event_state(tx, result_message, seq);
                    }

                    // Close unresponded copied model requests.
                    let mut unresponded: Vec<&ForkRequestedTurn> = requested_turns
                        .iter()
                        .filter(|turn| {
                            !responded_turns.contains(&turn.source_turn_id)
                                && !failed_turns.contains(&turn.source_turn_id)
                        })
                        .collect();
                    unresponded.sort_by_key(|turn| turn.seq);
                    for turn in unresponded {
                        let error = ErrorInfo::non_retryable(
                            "cancelled",
                            "Model request cancelled during fork",
                        );
                        tx.emit_event(EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn.mapped_turn_id.clone(),
                            trigger_message_id: turn.mapped_trigger_id.clone(),
                            reply_message_id: turn.mapped_reply_id.clone(),
                            error: error_to_payload(&error),
                        }));
                        tx.state.terminal_error = Some(TerminalErrorState {
                            error,
                            target_message_id: None,
                        });
                    }

                    // Checkpoint responded tool phases that never checkpointed.
                    let mut incomplete_responded: Vec<&ForkRequestedTurn> = requested_turns
                        .iter()
                        .filter(|turn| {
                            responded_turns.contains(&turn.source_turn_id)
                                && !failed_turns.contains(&turn.source_turn_id)
                                && !checkpointed_turns.contains(&turn.source_turn_id)
                        })
                        .collect();
                    incomplete_responded.sort_by_key(|turn| turn.seq);
                    for turn in incomplete_responded {
                        let consumed = fork_consumed_message_ids(tx, &turn.mapped_message_ids);
                        tx.emit_event(EventPayload::StepCheckpointed(StepCheckpointPayload {
                            turn_id: turn.mapped_turn_id.clone(),
                            reply_message_id: turn.mapped_reply_id.clone(),
                            consumed_message_ids: consumed,
                        }));
                    }

                    let boundary_source_seq = last_source_seq.unwrap_or(0);
                    let referenced_jobs = snapshot.referenced_background_jobs.clone();
                    tx.emit_event(EventPayload::ThreadForked(ThreadForkedPayload {
                        source_thread_id: source_id.to_string(),
                        boundary: ThreadForkedBoundaryPayload {
                            source_seq: boundary_source_seq,
                        },
                        referenced_background_jobs: referenced_jobs.clone(),
                        copied: Some(ThreadForkedCopiedPayload {
                            event_count: copied_count,
                            first_source_seq,
                            last_source_seq,
                        }),
                    }));

                    let hint_message_id = tx.next_message_id();
                    let snapshot_json = fork_jobs_snapshot_json(&referenced_jobs);
                    let hint_text = format!(
                        "<agos_forked source_thread_id=\"{}\" source_seq=\"{}\">\nThis thread was forked from {} at source sequence {}. The copied history is read-only context. Background tasks referenced in the copied history belong to the source thread and are not copied or run in this thread; their completion notifications will not be delivered here. Check the source thread or start new work to obtain their results.\n\nReferenced source background jobs: {}\n</agos_forked>",
                        source_id, boundary_source_seq, source_id, boundary_source_seq, snapshot_json
                    );
                    let metadata = json!({
                        "kind": "agos_forked",
                        "source_thread_id": source_id.to_string(),
                        "source_seq": boundary_source_seq,
                        "referenced_background_jobs": fork_jobs_metadata_json(&referenced_jobs),
                    })
                    .to_string();
                    let item = InboxItem::new(
                        hint_message_id.clone(),
                        InboxItemType::Synthetic,
                        DeliveryMode::Steer,
                        false,
                        MessageSource::System,
                        vec![ContentBlock::text(&hint_text, Provenance::System)],
                        hint_message_id.to_string(),
                        Some(metadata),
                        tx.now,
                    );
                    tx.enqueue_inbox(item)?;
                    tx.deliver_pending(std::slice::from_ref(&hint_message_id))?;
                    Ok(ForkOutcomeBase {
                        boundary_source_seq,
                        copied_event_count: copied_count,
                        fork_hint_message_id: hint_message_id,
                    })
                },
                false,
            )?;
            Ok(ForkOutcome {
                boundary_source_seq: base.boundary_source_seq,
                copied_event_count: base.copied_event_count,
                fork_hint_message_id: Some(base.fork_hint_message_id),
                events,
            })
        })?
    }

    /// Publish a hook-submitted extension event into the Thread lane.
    pub fn on_extension_event(&self, event: EventPayload) {
        let id = self.inner.id.clone();
        self.submit_async(move |inner| {
            let status = inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .status;
            if status != ThreadStatus::Active {
                return;
            }
            let _ = inner.commit(|tx| {
                let hooks = tx
                    .inner
                    .deps
                    .hooks
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                for hook in hooks.tool_hooks() {
                    if catch_unwind(AssertUnwindSafe(|| {
                        hook.on_extension_event(&id, &event, tx, tx.inner.deps.host.as_ref())
                    }))
                    .is_err()
                    {
                        tx.state
                            .hook_diagnostics
                            .push("tool.on_extension_event panicked; ignored".to_owned());
                    }
                }
                tx.emit_event(event.clone());
                Ok(())
            });
        });
    }

    /// Route a generic extension timer into the owning Thread lane.
    ///
    /// Timer events are non-blocking lane commands; timers arriving after a
    /// tombstone are dropped by the tombstone write guard.
    pub fn on_extension_timer(&self, key: ThreadTimerKey) {
        self.on_extension_timer_with_token(key, None);
    }

    /// Route a timer token from the kernel coordinator into the owning Thread
    /// lane and finish the host token once lane/hook execution completes.
    #[doc(hidden)]
    pub fn on_extension_timer_with_token(&self, key: ThreadTimerKey, token: Option<u64>) {
        let id = self.inner.id.clone();
        self.submit_async(move |inner| {
            let status = inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .status;
            if status == ThreadStatus::Active {
                let _ = inner.commit(|tx| {
                    if !tx.inner.deps.host.timer_active(&key) {
                        return Ok(());
                    }
                    let hooks = tx
                        .inner
                        .deps
                        .hooks
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone();
                    for hook in hooks.tool_hooks() {
                        if catch_unwind(AssertUnwindSafe(|| {
                            hook.on_timer(&id, &key, tx, tx.inner.deps.host.as_ref())
                        }))
                        .is_err()
                        {
                            tx.state
                                .hook_diagnostics
                                .push("tool.on_timer panicked; ignored".to_owned());
                        }
                    }
                    Ok(())
                });
            }
            if let Some(token) = token {
                inner.deps.host.finish_timer(&key, token);
            }
            inner.maybe_activate();
        });
    }
}

/// Fork snapshot returned by [`Thread::fork_snapshot`].
#[derive(Debug, Clone)]
pub struct ForkSnapshot {
    /// Source Bot.
    pub bot_id: BotId,
    /// Source Thread entity.
    pub entity: agos_domain::Thread,
    /// Last copied source Thread-local stream sequence (0 for empty source).
    pub boundary_seq: u64,
    /// Complete determined durable source history events in order.
    pub events: Vec<EventEnvelope>,
    /// Copied canonical history candidate.
    pub messages: Vec<Message>,
    /// Generic tool call records in start order.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Referenced source background Job facts (no output), in first-reference order.
    pub referenced_background_jobs: Vec<ReferencedBackgroundJobPayload>,
}

/// Outcome of populating a fork Thread from a [`ForkSnapshot`].
#[derive(Debug, Clone, Default)]
pub struct ForkOutcome {
    /// Last copied source Thread-local event sequence (0 when source empty).
    pub boundary_source_seq: u64,
    /// Number of copied source events.
    pub copied_event_count: u32,
    /// Deterministic synthetic fork hint message identifier.
    pub fork_hint_message_id: Option<MessageId>,
    /// Published fork event batch (thread.created + copied + tail + thread.forked + hint).
    pub events: Vec<EventEnvelope>,
}

struct ForkOutcomeBase {
    boundary_source_seq: u64,
    copied_event_count: u32,
    fork_hint_message_id: MessageId,
}

struct ForkRequestedTurn {
    seq: u64,
    source_turn_id: String,
    mapped_turn_id: String,
    mapped_trigger_id: String,
    mapped_reply_id: String,
    mapped_message_ids: Vec<String>,
}

struct ForkJobSnapshot {
    tool_name: String,
    job_type: JobTypePayload,
    status: String,
    child_thread_id: Option<String>,
    description: Option<String>,
}

#[derive(Default)]
struct ForkIdMap {
    messages: BTreeMap<MessageId, MessageId>,
    turns: BTreeMap<TurnId, TurnId>,
}

impl ForkIdMap {
    fn map_message(&mut self, source: &str, ids: &IdSource) -> Result<MessageId, ThreadError> {
        let source = MessageId::parse(source)
            .map_err(|error| ThreadError::InvalidInput(error.to_string()))?;
        if let Some(mapped) = self.messages.get(&source) {
            return Ok(mapped.clone());
        }
        let mapped = ids.next_message_id();
        self.messages.insert(source, mapped.clone());
        Ok(mapped)
    }

    fn map_turn(&mut self, source: &str, ids: &IdSource) -> Result<TurnId, ThreadError> {
        let source =
            TurnId::parse(source).map_err(|error| ThreadError::InvalidInput(error.to_string()))?;
        if let Some(mapped) = self.turns.get(&source) {
            return Ok(mapped.clone());
        }
        let mapped = ids.next_turn_id();
        self.turns.insert(source, mapped.clone());
        Ok(mapped)
    }
}

fn fork_copyable_events(events: &[EventEnvelope]) -> Vec<&EventEnvelope> {
    let delivered: HashSet<String> = events
        .iter()
        .filter_map(|event| match &event.payload {
            EventPayload::InboxDelivered(p) => Some(p.inbox_id.clone()),
            _ => None,
        })
        .collect();
    events
        .iter()
        .filter(|event| match &event.payload {
            EventPayload::ThreadCreated(_)
            | EventPayload::ThreadForked(_)
            | EventPayload::ThreadTerminated(_)
            | EventPayload::ThreadDeleted(_)
            | EventPayload::BotDeleted(_)
            | EventPayload::InboxCancelled(_)
            | EventPayload::InboxDeliveryChanged(_) => false,
            EventPayload::InboxEnqueued(p) => delivered.contains(&p.item.id),
            EventPayload::InboxDelivered(p) => delivered.contains(&p.inbox_id),
            _ => event.kind.is_durable(),
        })
        .collect()
}

fn referenced_jobs_from_events(events: &[&EventEnvelope]) -> Vec<ReferencedBackgroundJobPayload> {
    let mut order: Vec<String> = Vec::new();
    let mut snapshots: BTreeMap<String, ForkJobSnapshot> = BTreeMap::new();
    for event in events {
        match &event.payload {
            EventPayload::JobStarted(p) => {
                if !order.contains(&p.job_id) {
                    order.push(p.job_id.clone());
                }
                snapshots.insert(
                    p.job_id.clone(),
                    ForkJobSnapshot {
                        tool_name: p.tool_name.clone(),
                        job_type: p.job_type,
                        status: "running".to_owned(),
                        child_thread_id: p.child_thread_id.clone(),
                        description: p.description.clone(),
                    },
                );
            }
            EventPayload::JobCompleted(p) => {
                if let Some(snapshot) = snapshots.get_mut(&p.job_id) {
                    snapshot.status = match p.status {
                        JobCompletedStatusPayload::Completed => "completed",
                        JobCompletedStatusPayload::Error => "error",
                        JobCompletedStatusPayload::Cancelled => "cancelled",
                    }
                    .to_owned();
                }
            }
            _ => {}
        }
    }
    order
        .into_iter()
        .filter_map(|job_id| {
            snapshots
                .get(&job_id)
                .map(|snapshot| ReferencedBackgroundJobPayload {
                    job_id: job_id.clone(),
                    call_id: job_id,
                    tool_name: snapshot.tool_name.clone(),
                    job_type: snapshot.job_type,
                    status: snapshot.status.clone(),
                    child_thread_id: snapshot.child_thread_id.clone(),
                    description: snapshot.description.clone(),
                })
        })
        .collect()
}

fn transform_fork_message(
    message: &mut MessagePayload,
    fork_id: &ThreadId,
    map: &mut ForkIdMap,
    ids: &IdSource,
) -> Result<(), ThreadError> {
    let source_id = message.id.clone();
    let mapped = map.map_message(&source_id, ids)?;
    if message.dedup_key == source_id {
        message.dedup_key = mapped.to_string();
    }
    message.id = mapped.to_string();
    message.thread_id = fork_id.to_string();
    Ok(())
}

fn transform_fork_payload(
    payload: &EventPayload,
    fork_id: &ThreadId,
    map: &mut ForkIdMap,
    ids: &IdSource,
) -> Result<EventPayload, ThreadError> {
    let mut payload = payload.clone();
    match &mut payload {
        EventPayload::InboxEnqueued(p) => {
            let source_id = p.item.id.clone();
            let mapped = map.map_message(&source_id, ids)?;
            if p.item.dedup_key == source_id {
                p.item.dedup_key = mapped.to_string();
            }
            p.item.id = mapped.to_string();
        }
        EventPayload::InboxDelivered(p) => {
            let source_id = p.inbox_id.clone();
            let mapped = map.map_message(&source_id, ids)?;
            p.inbox_id = mapped.to_string();
            transform_fork_message(&mut p.message, fork_id, map, ids)?;
        }
        EventPayload::MessageAppended(p) => {
            transform_fork_message(p, fork_id, map, ids)?;
        }
        EventPayload::ModelRequested(p) => {
            p.turn_id = map.map_turn(&p.turn_id, ids)?.to_string();
            p.trigger_message_id = map.map_message(&p.trigger_message_id, ids)?.to_string();
            p.reply_message_id = map.map_message(&p.reply_message_id, ids)?.to_string();
            let mut mapped = Vec::with_capacity(p.message_ids.len());
            for id in &p.message_ids {
                mapped.push(map.map_message(id, ids)?.to_string());
            }
            p.message_ids = mapped;
        }
        EventPayload::ModelResponded(p) => {
            p.turn_id = map.map_turn(&p.turn_id, ids)?.to_string();
            p.reply_message_id = map.map_message(&p.reply_message_id, ids)?.to_string();
        }
        EventPayload::ModelFailed(p) => {
            p.turn_id = map.map_turn(&p.turn_id, ids)?.to_string();
            p.trigger_message_id = map.map_message(&p.trigger_message_id, ids)?.to_string();
            p.reply_message_id = map.map_message(&p.reply_message_id, ids)?.to_string();
        }
        EventPayload::StepCheckpointed(p) => {
            p.turn_id = map.map_turn(&p.turn_id, ids)?.to_string();
            p.reply_message_id = map.map_message(&p.reply_message_id, ids)?.to_string();
            let mut mapped = Vec::with_capacity(p.consumed_message_ids.len());
            for id in &p.consumed_message_ids {
                mapped.push(map.map_message(id, ids)?.to_string());
            }
            p.consumed_message_ids = mapped;
        }
        EventPayload::TurnResumed(p) => {
            p.trigger_message_id = map.map_message(&p.trigger_message_id, ids)?.to_string();
        }
        EventPayload::ToolCallStarted(p) => {
            p.turn_id = map.map_turn(&p.turn_id, ids)?.to_string();
            p.reply_message_id = map.map_message(&p.reply_message_id, ids)?.to_string();
        }
        EventPayload::JobStarted(p) => {
            p.turn_id = map.map_turn(&p.turn_id, ids)?.to_string();
            p.reply_message_id = map.map_message(&p.reply_message_id, ids)?.to_string();
            if let Some(notification_id) = &p.notification_id {
                p.notification_id = Some(map.map_message(notification_id, ids)?.to_string());
            }
        }
        EventPayload::JobBackgrounded(p) => {
            p.notification_id = map.map_message(&p.notification_id, ids)?.to_string();
        }
        EventPayload::JobWaitConsumed(p) => {
            if let Some(notification_id) = &p.notification_id {
                p.notification_id = Some(map.map_message(notification_id, ids)?.to_string());
            }
        }
        _ => {}
    }
    Ok(payload)
}

fn fork_event_message(payload: &EventPayload) -> Result<Option<Message>, ThreadError> {
    match payload {
        EventPayload::InboxDelivered(p) => Ok(Some(message_from_payload(p.message.clone())?)),
        EventPayload::MessageAppended(p) => Ok(Some(message_from_payload(p.clone())?)),
        _ => Ok(None),
    }
}

fn apply_restored_event_state(tx: &mut ThreadTxn<'_>, message: Message, seq: u64) {
    if message.item_type() == Some(MessageItemType::User)
        && let Some(error) = tx.state.terminal_error.as_mut()
        && error.target_message_id.is_none()
    {
        error.target_message_id = Some(message.id().clone());
    }
    tx.state
        .message_first_seqs
        .insert(message.id().clone(), seq);
    tx.state.messages.push(message);
}

fn fork_consumed_message_ids(tx: &ThreadTxn<'_>, message_ids: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for id in message_ids {
        let Ok(parsed) = MessageId::parse(id) else {
            continue;
        };
        let Some(message) = tx
            .state
            .messages
            .iter()
            .find(|message| message.id() == &parsed)
        else {
            continue;
        };
        if message.item_type().is_some() && !out.contains(id) {
            out.push(id.clone());
        }
    }
    out
}

fn fork_jobs_metadata_json(jobs: &[ReferencedBackgroundJobPayload]) -> Value {
    Value::Array(
        jobs.iter()
            .map(|job| {
                json!({
                    "job_id": job.job_id,
                    "call_id": job.call_id,
                    "tool_name": job.tool_name,
                    "job_type": serde_json::to_value(job.job_type)
                        .unwrap_or(Value::Null),
                    "status": job.status,
                    "child_thread_id": job.child_thread_id,
                    "description": job.description,
                })
            })
            .collect(),
    )
}

fn fork_jobs_snapshot_json(jobs: &[ReferencedBackgroundJobPayload]) -> String {
    serde_json::to_string(&fork_jobs_metadata_json(jobs))
        .expect("serializing fork job snapshot cannot fail")
}

fn message_from_payload(payload: MessagePayload) -> Result<Message, ThreadError> {
    crate::payload::message_from_payload(payload)
}

fn drain_lane(inner: Arc<ThreadInner>) {
    loop {
        let job = inner
            .lane
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        let Some(job) = job else {
            inner.draining.store(false, Ordering::SeqCst);
            let has_more = !inner
                .lane
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty();
            if has_more && !inner.draining.swap(true, Ordering::SeqCst) {
                continue;
            }
            break;
        };
        job(&inner);
    }
}

trait InboxDedupPlaceholder {
    fn deduplicated_placeholder(&self) -> bool;
}

impl InboxDedupPlaceholder for InboxItem {
    fn deduplicated_placeholder(&self) -> bool {
        true
    }
}

fn effective_dedup(dedup_key: &str, id: &MessageId) -> String {
    if dedup_key.is_empty() {
        id.to_string()
    } else {
        dedup_key.to_owned()
    }
}

fn message_from_item(thread_id: &ThreadId, item: &InboxItem) -> Message {
    Message::from_parts(
        item.id.clone(),
        thread_id.clone(),
        Some(message_item_type(item.item_type)),
        item.source.clone(),
        item.content.clone(),
        item.wake,
        effective_dedup(&item.dedup_key, &item.id),
        item.metadata.clone(),
        item.created_at,
    )
}

fn inbox_item_from_message(base: &InboxItem, message: &Message) -> InboxItem {
    InboxItem::new(
        message.id().clone(),
        match message
            .item_type()
            .unwrap_or(message_item_type(base.item_type))
        {
            MessageItemType::User => InboxItemType::User,
            MessageItemType::Synthetic => InboxItemType::Synthetic,
        },
        base.delivery,
        message.wake(),
        message.source().clone(),
        message.content().to_vec(),
        effective_dedup(message.dedup_key(), message.id()),
        message.metadata().map(str::to_owned),
        message.created_at(),
    )
}

fn message_item_type(item_type: InboxItemType) -> MessageItemType {
    match item_type {
        InboxItemType::User => MessageItemType::User,
        InboxItemType::Synthetic => MessageItemType::Synthetic,
    }
}

fn tool_result_message(
    id: MessageId,
    thread_id: &ThreadId,
    tool_name: &str,
    call_id: &ToolCallId,
    content: &str,
    is_error: bool,
    created_at: Timestamp,
) -> Message {
    Message::new(
        id,
        thread_id.clone(),
        MessageSource::Tool {
            name: tool_name.to_owned(),
        },
        vec![ContentBlock::tool_result(
            call_id.clone(),
            content,
            is_error,
            Provenance::Tool {
                name: tool_name.to_owned(),
            },
        )],
        false,
        call_id.to_string(),
        created_at,
    )
}

impl ThreadInner {
    fn handle_model_dispatch(
        self: &Arc<Self>,
        request_id: RequestId,
        turn_id: &TurnId,
    ) -> Result<(), ThreadError> {
        // Phase 1: prepare delivery/context in lane and publish delivery events.
        let prepared = self.commit(|tx| {
            if tx.state.status != ThreadStatus::Active {
                let _ = self
                    .deps
                    .scheduler
                    .release_model_slot(agos_scheduler::ReleaseModelSlotCommand { request_id });
                return Ok(None);
            }
            let Some(meta) = tx.state.turns.get(turn_id).cloned() else {
                let _ = self
                    .deps
                    .scheduler
                    .release_model_slot(agos_scheduler::ReleaseModelSlotCommand { request_id });
                return Ok(None);
            };
            let mut meta = meta;
            if !meta.prepared {
                let batch_ids: Vec<MessageId> = match meta.delivery {
                    DeliveryKind::Continuation => tx
                        .state
                        .pending_inbox
                        .iter()
                        .filter(|item| item.delivery == DeliveryMode::Steer)
                        .map(|item| item.id.clone())
                        .collect(),
                    DeliveryKind::Initial => {
                        let steer: Vec<MessageId> = tx
                            .state
                            .pending_inbox
                            .iter()
                            .filter(|item| item.delivery == DeliveryMode::Steer)
                            .map(|item| item.id.clone())
                            .collect();
                        if !steer.is_empty() {
                            steer
                        } else if tx.state.pending_waking().is_empty() {
                            Vec::new()
                        } else {
                            tx.state
                                .pending_inbox
                                .first()
                                .map(|item| vec![item.id.clone()])
                                .unwrap_or_default()
                        }
                    }
                };
                if batch_ids.is_empty() && !meta.fixed_trigger {
                    let _ = self
                        .deps
                        .scheduler
                        .release_model_slot(agos_scheduler::ReleaseModelSlotCommand { request_id });
                    tx.state.turns.remove(turn_id);
                    return Ok(None);
                }
                let delivered = if batch_ids.is_empty() {
                    Vec::new()
                } else {
                    tx.deliver_pending(&batch_ids)?
                };
                if !meta.fixed_trigger && !delivered.is_empty() {
                    let last_wake = delivered
                        .iter()
                        .rev()
                        .find(|message| message.wake())
                        .map(|message| message.id().clone());
                    meta.trigger_message_id = last_wake.unwrap_or_else(|| {
                        batch_ids
                            .last()
                            .cloned()
                            .unwrap_or_else(|| meta.trigger_message_id.clone())
                    });
                }
                meta.consumed_message_ids = batch_ids;
                meta.prepared = true;
                tx.state.turns.insert(turn_id.clone(), meta.clone());
            }
            let first_request = !meta.model_requested;
            if first_request {
                let hooks = self
                    .deps
                    .hooks
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                let host = self.deps.host.as_ref();
                let mut hook_messages = tx.state.messages.clone();
                let mut contributions = Vec::new();
                for hook in hooks.context_hooks() {
                    match catch_unwind(AssertUnwindSafe(|| {
                        hook.on_wake_sync(
                            &WakeContext {
                                bot_id: self.bot_id.clone(),
                                thread_id: self.id.clone(),
                                turn_id: turn_id.clone(),
                                trigger_message_id: meta.trigger_message_id.clone(),
                                messages: hook_messages.clone(),
                            },
                            host,
                        )
                    })) {
                        Ok(returned) => {
                            for contribution in returned {
                                hook_messages.push(contribution.message.clone());
                                contributions.push(contribution.message);
                            }
                        }
                        Err(_) => tx
                            .state
                            .hook_diagnostics
                            .push("context.on_wake_sync panicked; degraded".to_owned()),
                    }
                }
                let wake_ctx = WakeContext {
                    bot_id: self.bot_id.clone(),
                    thread_id: self.id.clone(),
                    turn_id: turn_id.clone(),
                    trigger_message_id: meta.trigger_message_id.clone(),
                    messages: hook_messages,
                };
                for hook in hooks.context_hooks() {
                    if catch_unwind(AssertUnwindSafe(|| hook.pre_retrieval(&wake_ctx, host)))
                        .is_err()
                    {
                        tx.state
                            .hook_diagnostics
                            .push("context.pre_retrieval panicked; degraded".to_owned());
                    }
                }
                for hook in hooks.context_hooks() {
                    match catch_unwind(AssertUnwindSafe(|| hook.inject_context(&wake_ctx, host))) {
                        Ok(returned) => contributions.extend(
                            returned
                                .into_iter()
                                .map(|contribution| contribution.message),
                        ),
                        Err(_) => tx
                            .state
                            .hook_diagnostics
                            .push("context.inject_context panicked; degraded".to_owned()),
                    }
                }
                meta.context_contributions = contributions;
                if let Some(state_meta) = tx.state.turns.get_mut(turn_id) {
                    state_meta.context_contributions = meta.context_contributions.clone();
                }
            }
            let context = build_projection(tx, &meta.context_contributions)?;
            let turn_started = TurnStartedPayload {
                turn_id: turn_id.to_string(),
                trigger_message_id: meta.trigger_message_id.to_string(),
                reply_message_id: meta.reply_message_id.to_string(),
            };
            let token = CancellationToken::new();
            if first_request {
                let message_ids: Vec<String> =
                    if meta.fixed_trigger || meta.delivery == DeliveryKind::Continuation {
                        Vec::new()
                    } else {
                        meta.consumed_message_ids
                            .iter()
                            .map(ToString::to_string)
                            .collect()
                    };
                let requested = EventPayload::ModelRequested(ModelRequestPayload {
                    turn_id: turn_id.to_string(),
                    trigger_message_id: meta.trigger_message_id.to_string(),
                    reply_message_id: meta.reply_message_id.to_string(),
                    message_ids,
                });
                tx.emit_event(requested);
                tx.emit_event(EventPayload::TurnStarted(turn_started));
                tx.state
                    .consumed_message_ids
                    .insert(meta.trigger_message_id.clone());
                for id in &meta.consumed_message_ids {
                    tx.state.consumed_message_ids.insert(id.clone());
                }
            }
            if let Some(meta) = tx.state.turns.get_mut(turn_id) {
                meta.model_requested = true;
            }
            tx.state.model_leases.insert(
                request_id,
                ModelLease {
                    cancellation: token.clone(),
                },
            );
            Ok(Some((meta, context, token)))
        })?;
        let Some((meta, projected_messages, token)) = prepared else {
            return Ok(());
        };
        let tools = self.model_tool_definitions();
        let request = ModelRequest::new(projected_messages)
            .with_tools(tools)
            .with_cancellation(token.clone());
        let driver = Arc::clone(&self.deps.driver);
        let thread = Thread {
            inner: Arc::clone(self),
        };
        let turn_id = turn_id.clone();
        self.deps.executor.spawn(
            format!("agos-model-{}", self.id),
            Box::new(move || {
                run_model_worker(thread, driver, request, request_id, turn_id, token, meta);
            }),
        );
        Ok(())
    }

    fn model_tool_definitions(&self) -> Vec<ToolDefinition> {
        let hooks = self
            .deps
            .hooks
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        hooks
            .tool_specs(&self.id)
            .into_values()
            .map(|spec| {
                let mut definition = ToolDefinition::new(spec.name, spec.parameters);
                if let Some(description) = spec.description {
                    definition = definition.with_description(description);
                }
                definition
            })
            .collect()
    }

    fn handle_model_outcome(
        self: &Arc<Self>,
        outcome: ModelWorkerOutcome,
    ) -> Result<(), ThreadError> {
        match outcome {
            ModelWorkerOutcome::Completed {
                request_id,
                turn_id,
                finish_reason,
                usage,
                text,
                tool_calls,
                block_started,
            } => {
                let mut child_outcome: Option<ChildTurnOutcome> = None;
                let mut post_hooks = Vec::new();
                let response = self.commit(|tx| {
                    if let Some(lease) = tx.state.model_leases.get(&request_id)
                        && lease.cancellation.is_cancelled()
                    {
                        tx.state.model_leases.remove(&request_id);
                        let _ = tx.inner.deps.scheduler.release_model_slot(
                            agos_scheduler::ReleaseModelSlotCommand { request_id },
                        );
                        return Ok(None);
                    }
                    let Some(meta) = tx.state.turns.get(&turn_id).cloned() else {
                        tx.state.model_leases.remove(&request_id);
                        let _ = tx.inner.deps.scheduler.release_model_slot(
                            agos_scheduler::ReleaseModelSlotCommand { request_id },
                        );
                        return Ok(None);
                    };
                    if !meta.model_requested {
                        tx.state.model_leases.remove(&request_id);
                        let _ = tx.inner.deps.scheduler.release_model_slot(
                            agos_scheduler::ReleaseModelSlotCommand { request_id },
                        );
                        return Ok(None);
                    }
                    let provenance = Provenance::Model {
                        driver: tx.inner.deps.driver.driver_name().to_owned(),
                        model: tx.inner.deps.driver.model_name().to_owned(),
                    };
                    let mut content = Vec::new();
                    if block_started || !text.is_empty() {
                        content.push(ContentBlock::text(text.clone(), provenance.clone()));
                    }
                    let mut specs = Vec::new();
                    for (accumulated, call_id) in tool_calls
                        .into_iter()
                        .zip((0..).map(|_| tx.inner.deps.ids.next_tool_call_id()))
                    {
                        let name = accumulated.name.unwrap_or_default();
                        let input_value: Value = if accumulated.arguments.trim().is_empty() {
                            json!({})
                        } else {
                            serde_json::from_str(&accumulated.arguments)
                                .unwrap_or_else(|_| Value::String(accumulated.arguments.clone()))
                        };
                        let input_text =
                            serde_json::to_string(&input_value).unwrap_or_else(|_| "{}".to_owned());
                        content.push(ContentBlock::tool_call(
                            call_id.clone(),
                            name.clone(),
                            input_text,
                            provenance.clone(),
                        ));
                        specs.push(ToolStartRequest {
                            call_id: call_id.clone(),
                            turn_id: turn_id.clone(),
                            reply_message_id: meta.reply_message_id.clone(),
                            provider_call_id: accumulated.provider_call_id,
                            tool_name: name,
                            input: input_value,
                            idempotency_key: call_id.to_string(),
                            attempt: 1,
                        });
                    }
                    let reply = Message::new(
                        meta.reply_message_id.clone(),
                        tx.inner.id.clone(),
                        MessageSource::Model,
                        content.clone(),
                        false,
                        meta.reply_message_id.as_str().to_owned(),
                        tx.now,
                    );
                    let response_payload = EventPayload::ModelResponded(ModelResponsePayload {
                        turn_id: turn_id.to_string(),
                        reply_message_id: meta.reply_message_id.to_string(),
                        content: content
                            .iter()
                            .map(content_to_payload)
                            .collect::<Result<Vec<_>, _>>()?,
                        finish_reason,
                        usage: usage.clone().map(value_to_json),
                    });
                    tx.emit_event(response_payload);
                    tx.append_message(reply.clone())?;
                    let has_tools = !specs.is_empty();
                    if !has_tools {
                        let checkpoint = EventPayload::StepCheckpointed(StepCheckpointPayload {
                            turn_id: turn_id.to_string(),
                            reply_message_id: meta.reply_message_id.to_string(),
                            consumed_message_ids: meta
                                .consumed_message_ids
                                .iter()
                                .map(ToString::to_string)
                                .collect(),
                        });
                        tx.emit_event(checkpoint);
                        tx.emit_event(EventPayload::TurnCompleted(TurnCompletedPayload {
                            turn_id: turn_id.to_string(),
                            reply_message_id: meta.reply_message_id.to_string(),
                            message: message_to_payload(&reply)?,
                            finish_reason,
                            usage: usage.map(value_to_json),
                        }));
                        tx.state.turns.remove(&turn_id);
                        tx.state.model_leases.remove(&request_id);
                        let _ = tx.inner.deps.scheduler.complete_model_success(
                            agos_scheduler::ModelSuccessCommand {
                                request_id,
                                completion: ModelCompletion::Finished,
                                now_ms: tx.now.as_unix_millis(),
                            },
                        );
                        if tx.state.entity.parent_thread_id().is_some() {
                            let output = reply
                                .content()
                                .iter()
                                .filter_map(ContentBlock::text_content)
                                .collect::<String>();
                            child_outcome = Some(ChildTurnOutcome::Completed { output });
                        }
                        let host = Arc::clone(&tx.inner.deps.host);
                        let hooks = Arc::clone(&tx.inner.deps.hooks);
                        let thread_id = tx.inner.id.clone();
                        post_hooks.push(Box::new(move || {
                            let ctx = ChildTurnFinishedContext {
                                thread_id: thread_id.clone(),
                                outcome: ChildTurnOutcome::Completed {
                                    output: String::new(),
                                },
                            };
                            let _ = ctx;
                            let _ = &host;
                            let _ = &hooks;
                        }));
                        Ok(Some(true))
                    } else {
                        for spec in &specs {
                            tx.start_tool_call(spec)?;
                        }
                        tx.emit_event(EventPayload::TurnCompleted(TurnCompletedPayload {
                            turn_id: turn_id.to_string(),
                            reply_message_id: meta.reply_message_id.to_string(),
                            message: message_to_payload(&reply)?,
                            finish_reason,
                            usage: usage.map(value_to_json),
                        }));
                        let next_turn_id = tx.inner.deps.ids.next_turn_id();
                        let next_reply_id = tx.inner.deps.ids.next_message_id();
                        tx.state.turns.remove(&turn_id);
                        tx.state.turns.insert(
                            next_turn_id.clone(),
                            TurnMeta {
                                turn_id: next_turn_id.clone(),
                                trigger_message_id: meta.trigger_message_id.clone(),
                                reply_message_id: next_reply_id,
                                consumed_message_ids: Vec::new(),
                                delivery: DeliveryKind::Continuation,
                                fixed_trigger: true,
                                prepared: false,
                                model_requested: false,
                                block_started: false,
                                context_contributions: Vec::new(),
                            },
                        );
                        tx.state.step = Some(StepState {
                            turn_id: turn_id.clone(),
                            reply_message_id: meta.reply_message_id.clone(),
                            consumed_message_ids: meta.consumed_message_ids.clone(),
                            pending: specs.iter().map(|spec| spec.call_id.clone()).collect(),
                        });
                        let completion = ModelCompletion::ToolCalls {
                            continuation: TurnRequest {
                                turn_id: next_turn_id,
                                driver: tx.inner.deps.driver.driver_name().to_owned(),
                                model: tx.inner.deps.driver.model_name().to_owned(),
                            },
                            tool_calls: specs.iter().map(|spec| spec.call_id.to_string()).collect(),
                        };
                        let _ = tx.inner.deps.scheduler.complete_model_success(
                            agos_scheduler::ModelSuccessCommand {
                                request_id,
                                completion,
                                now_ms: tx.now.as_unix_millis(),
                            },
                        );
                        tx.state.model_leases.remove(&request_id);
                        let start_ctx = ToolStartContext {
                            bot_id: tx.inner.bot_id.clone(),
                            thread_id: tx.inner.id.clone(),
                            calls: specs.clone(),
                        };
                        let host = Arc::clone(&tx.inner.deps.host);
                        let hooks = Arc::clone(&tx.inner.deps.hooks);
                        tx.push_post_action(Box::new(move || {
                            let hooks =
                                hooks.read().unwrap_or_else(PoisonError::into_inner).clone();
                            for hook in hooks.tool_hooks() {
                                let ctx = start_ctx.clone();
                                let host = Arc::clone(&host);
                                let _ = catch_unwind(AssertUnwindSafe(|| {
                                    hook.start_tool_calls(ctx, host);
                                }));
                            }
                        }));
                        Ok(Some(false))
                    }
                })?;
                let _ = child_outcome;
                if let Some(true) = response {
                    let child_finished = {
                        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                        state.entity.parent_thread_id().is_some()
                    };
                    if child_finished {
                        self.notify_child_completed();
                    }
                    self.maybe_activate();
                }
                let _ = post_hooks;
                Ok(())
            }
            ModelWorkerOutcome::Failed {
                request_id,
                turn_id,
                error,
                panicked,
            } => {
                let child_error: Option<ErrorInfo> = if panicked {
                    Some(ErrorInfo::non_retryable(
                        "model_driver_panic",
                        "model driver panicked while processing the request",
                    ))
                } else {
                    None
                };
                let result = self.commit(|tx| {
                    if let Some(lease) = tx.state.model_leases.get(&request_id)
                        && lease.cancellation.is_cancelled()
                    {
                        tx.state.model_leases.remove(&request_id);
                        let _ = tx.inner.deps.scheduler.release_model_slot(
                            agos_scheduler::ReleaseModelSlotCommand { request_id },
                        );
                        return Ok(false);
                    }
                    let Some(meta) = tx.state.turns.get(&turn_id).cloned() else {
                        tx.state.model_leases.remove(&request_id);
                        let _ = tx.inner.deps.scheduler.release_model_slot(
                            agos_scheduler::ReleaseModelSlotCommand { request_id },
                        );
                        return Ok(false);
                    };
                    let error = match &child_error {
                        Some(error) => error.clone(),
                        None => {
                            let kind = error.kind();
                            let retryable = kind != ModelErrorKind::Cancelled
                                && error.retryable() == Some(true)
                                && error.agos_code() != Some("cancelled");
                            let agos_code = error
                                .agos_code()
                                .map(str::to_owned)
                                .unwrap_or_else(|| kind.to_string());
                            if retryable {
                                let report = RetryFailureReport {
                                    error: RetryErrorInfo {
                                        agos_code: agos_code.clone(),
                                        message: error.message().to_owned(),
                                    },
                                    retry_after_ms: None,
                                    is_timeout: error.is_timeout(),
                                };
                                let now_ms = tx.now.as_unix_millis();
                                let outcome = tx
                                    .inner
                                    .deps
                                    .scheduler
                                    .report_model_retryable_failure(
                                        RetryableModelFailureCommand {
                                            request_id,
                                            report,
                                            now_ms,
                                        },
                                    );
                                match outcome {
                                    RetryFailureOutcome::Scheduled { .. } => {
                                        tx.state.model_leases.remove(&request_id);
                                        return Ok(false);
                                    }
                                    RetryFailureOutcome::Ignored { .. } => {
                                        tx.state.model_leases.remove(&request_id);
                                        tx.state.turns.remove(&turn_id);
                                        return Ok(false);
                                    }
                                    RetryFailureOutcome::Exhausted {
                                        attempt_count,
                                        last_error,
                                        ..
                                    } => ErrorInfo::non_retryable(
                                        "retry_exhausted",
                                        format!(
                                            "Retry attempts exhausted after {attempt_count} attempts: {}: {}",
                                            last_error.agos_code, last_error.message
                                        ),
                                    ),
                                }
                            } else {
                                ErrorInfo::non_retryable(agos_code, error.message().to_owned())
                            }
                        }
                    };
                    let payload = EventPayload::ModelFailed(ModelFailedPayload {
                        turn_id: turn_id.to_string(),
                        trigger_message_id: meta.trigger_message_id.to_string(),
                        reply_message_id: meta.reply_message_id.to_string(),
                        error: error_to_payload(&error),
                    });
                    tx.emit_event(payload);
                    tx.emit_event(EventPayload::TurnFailed(TurnFailedPayload {
                        turn_id: turn_id.to_string(),
                        error: error_to_payload(&error),
                    }));
                    tx.state.terminal_error = Some(TerminalErrorState {
                        error: error.clone(),
                        target_message_id: None,
                    });
                    tx.state.turns.remove(&turn_id);
                    tx.state.model_leases.remove(&request_id);
                    let _ = tx.inner.deps.scheduler.complete_model_fatal_failure(
                        agos_scheduler::ModelFatalFailureCommand { request_id },
                    );
                    Ok(true)
                })?;
                if result {
                    self.notify_child_failed(child_error);
                    self.maybe_activate();
                }
                Ok(())
            }
        }
    }

    fn notify_child_completed(self: &Arc<Self>) {
        let output = {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state
                .messages
                .iter()
                .rev()
                .find(|message| message.source() == &MessageSource::Model)
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default()
        };
        self.notify_child_finished(ChildTurnOutcome::Completed { output });
    }

    fn notify_child_failed(self: &Arc<Self>, error: Option<ErrorInfo>) {
        if let Some(error) = error {
            self.notify_child_finished(ChildTurnOutcome::Failed { error });
        }
    }

    fn notify_child_finished(self: &Arc<Self>, outcome: ChildTurnOutcome) {
        let hooks = self
            .deps
            .hooks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let ctx = ChildTurnFinishedContext {
            thread_id: self.id.clone(),
            outcome,
        };
        for hook in hooks.tool_hooks() {
            if catch_unwind(AssertUnwindSafe(|| {
                hook.on_child_turn_finished(&ctx, self.deps.host.as_ref())
            }))
            .is_err()
            {
                self.state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .hook_diagnostics
                    .push("tool.on_child_turn_finished panicked; ignored".to_owned());
            }
        }
    }

    fn recover_thread(
        self: &Arc<Self>,
        input: RecoveryInput,
    ) -> Result<RecoveryOutcome, ThreadError> {
        let mut resumed_info: Option<RecoveryResume> = None;
        let mut exhausted_info: Option<RecoveryExhausted> = None;
        let mut fixed_trigger: Option<MessageId> = None;
        let (runnable, events) = self.commit_tracked(|tx| {
            if tx.state.recovery_ran {
                return Ok(false);
            }
            tx.state.recovery_ran = true;
            let max_attempts = input.max_restart_resume_attempts;
            let is_root = tx.state.entity.parent_thread_id().is_none();
            let mut closed_open_trigger: Option<MessageId> = None;
            // 1. Cancel stale started tool calls with hook job cleanup interleaved.
            let stale_calls = tx.state.started_tool_calls_list();
            let hooks = tx
                .inner
                .deps
                .hooks
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            for tool in stale_calls {
                let error = ErrorInfo::non_retryable("cancelled", "Tool call cancelled");
                tx.state
                    .tool_calls
                    .get_mut(&tool.call_id)
                    .expect("stale tool exists");
                tx.fail_tool_event_only(&tool.call_id, error)?;
                let ctx = RecoverStaleToolContext {
                    bot_id: tx.inner.bot_id.clone(),
                    thread_id: tx.inner.id.clone(),
                    tool_call: tool.clone(),
                };
                for hook in hooks.lifecycle_hooks() {
                    if catch_unwind(AssertUnwindSafe(|| {
                        hook.on_recover_stale_tool(&ctx, tx, tx.inner.deps.host.as_ref())
                    }))
                    .is_err()
                    {
                        tx.state
                            .hook_diagnostics
                            .push("lifecycle.on_recover_stale_tool panicked; ignored".to_owned());
                    }
                }
                tx.append_tool_result_message(
                    &tool.call_id,
                    "Tool call cancelled".to_owned(),
                    true,
                )?;
            }
            // 2. Checkpoint responded incomplete turns with no remaining started tools.
            let turns = tx.state.restore_turns.clone();
            for turn in &turns {
                if turn.responded_seq.is_some()
                    && turn.failed_seq.is_none()
                    && turn.checkpointed_seq.is_none()
                {
                    let remaining = tx.state.tool_start_order.iter().any(|id| {
                        tx.state.tool_calls.get(id).is_some_and(|record| {
                            record.turn_id == turn.turn_id
                                && record.status == ToolCallStatus::Started
                        })
                    });
                    if remaining {
                        continue;
                    }
                    let consumed = consumed_ids_for_turn(tx, &turn.message_ids);
                    let payload = EventPayload::StepCheckpointed(StepCheckpointPayload {
                        turn_id: turn.turn_id.to_string(),
                        reply_message_id: turn.reply_message_id.to_string(),
                        consumed_message_ids: consumed,
                    });
                    tx.emit_event(payload);
                }
            }
            // 3. Remaining running background work cleanup.
            let closed = tx.state.started_tool_calls_list();
            let ctx = RecoverRemainingContext {
                bot_id: tx.inner.bot_id.clone(),
                thread_id: tx.inner.id.clone(),
                closed_calls: closed,
            };
            for hook in hooks.lifecycle_hooks() {
                if catch_unwind(AssertUnwindSafe(|| {
                    hook.on_recover_remaining(&ctx, tx, tx.inner.deps.host.as_ref())
                }))
                .is_err()
                {
                    tx.state
                        .hook_diagnostics
                        .push("lifecycle.on_recover_remaining panicked; ignored".to_owned());
                }
            }
            // 4. Close open model attempts.
            for turn in &turns {
                let open_model = turn.requested_seq.is_some()
                    && turn.responded_seq.is_none()
                    && turn.failed_seq.is_none();
                if !open_model {
                    continue;
                }
                let error = ErrorInfo::non_retryable("cancelled", "Model request cancelled");
                let payload = EventPayload::ModelFailed(ModelFailedPayload {
                    turn_id: turn.turn_id.to_string(),
                    trigger_message_id: turn.trigger_message_id.to_string(),
                    reply_message_id: turn.reply_message_id.to_string(),
                    error: error_to_payload(&error),
                });
                tx.emit_event(payload);
                tx.state.terminal_error = Some(TerminalErrorState {
                    error,
                    target_message_id: None,
                });
                closed_open_trigger = Some(turn.trigger_message_id.clone());
            }
            // 5. Missing terminal job notifications.
            let ctx = RecoverNotificationsContext {
                bot_id: tx.inner.bot_id.clone(),
                thread_id: tx.inner.id.clone(),
            };
            for hook in hooks.lifecycle_hooks() {
                if catch_unwind(AssertUnwindSafe(|| {
                    hook.on_recover_notifications(&ctx, tx, tx.inner.deps.host.as_ref())
                }))
                .is_err()
                {
                    tx.state
                        .hook_diagnostics
                        .push("lifecycle.on_recover_notifications panicked; ignored".to_owned());
                }
            }
            // 6. Top-level auto-resume logic.
            if is_root && !tx.state.interrupted_suspended {
                let mut trigger = closed_open_trigger.clone();
                if trigger.is_none() {
                    let mut responded_incomplete = turns
                        .iter()
                        .filter(|turn| {
                            turn.responded_seq.is_some()
                                && turn.failed_seq.is_none()
                                && turn.checkpointed_seq.is_none()
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    responded_incomplete
                        .sort_by_key(|turn| std::cmp::Reverse(turn_activity_seq(turn)));
                    trigger = responded_incomplete
                        .first()
                        .map(|turn| turn.trigger_message_id.clone());
                }
                if trigger.is_none() {
                    trigger = find_continuation_due_trigger(tx, &turns);
                }
                if trigger.is_none() {
                    trigger = find_unconsumed_delivered_trigger(tx, &turns);
                }
                if let Some(trigger_id) = trigger {
                    let already = tx
                        .state
                        .resume_counts
                        .get(&trigger_id)
                        .copied()
                        .unwrap_or(0);
                    let attempt = already.saturating_add(1);
                    if attempt > max_attempts {
                        let turn_id = tx.inner.deps.ids.next_turn_id();
                        let reply_id = tx.inner.deps.ids.next_message_id();
                        let error =
                            ErrorInfo::non_retryable("resume_exhausted", RESUME_EXHAUSTED_MESSAGE);
                        let payload = EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn_id.to_string(),
                            trigger_message_id: trigger_id.to_string(),
                            reply_message_id: reply_id.to_string(),
                            error: error_to_payload(&error),
                        });
                        tx.emit_event(payload);
                        tx.state.terminal_error = Some(TerminalErrorState {
                            error,
                            target_message_id: None,
                        });
                        exhausted_info = Some(RecoveryExhausted {
                            trigger_message_id: trigger_id.clone(),
                            turn_id,
                            reply_message_id: reply_id,
                        });
                    } else {
                        tx.emit_event(EventPayload::TurnResumed(TurnResumedPayload {
                            trigger_message_id: trigger_id.to_string(),
                            attempt,
                        }));
                        tx.state.resume_counts.insert(trigger_id.clone(), attempt);
                        let notice_id = tx.inner.deps.ids.next_message_id();
                        let metadata = serde_json::to_string(&json!({"notice": "restart"}))
                            .expect("serializing notice metadata cannot fail");
                        let item = InboxItem::new(
                            notice_id.clone(),
                            InboxItemType::Synthetic,
                            DeliveryMode::Steer,
                            true,
                            MessageSource::System,
                            vec![ContentBlock::text(RESTART_NOTICE_TEXT, Provenance::System)],
                            notice_id.to_string(),
                            Some(metadata),
                            input.now,
                        );
                        tx.enqueue_inbox(item)?;
                        tx.state.recovery_fixed_trigger = Some(trigger_id.clone());
                        fixed_trigger = Some(trigger_id.clone());
                        resumed_info = Some(RecoveryResume {
                            trigger_message_id: trigger_id,
                            attempt,
                            notice_message_id: notice_id,
                        });
                    }
                }
            }
            let mut runnable = false;
            if is_root && !tx.state.interrupted_suspended && !tx.state.pending_waking().is_empty() {
                runnable = true;
            }
            tx.state.restore_turns.clear();
            tx.state.restore_checkpoints.clear();
            Ok(runnable)
        })?;
        Ok(RecoveryOutcome {
            events,
            runnable,
            fixed_trigger,
            resumed: resumed_info,
            exhausted: exhausted_info,
        })
    }
}

fn close_thread_work(tx: &mut ThreadTxn<'_>, _interrupt: bool) -> Result<(), ThreadError> {
    let started = tx.state.started_tool_calls_list();
    let hooks = tx
        .inner
        .deps
        .hooks
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let mut closed_calls = Vec::new();
    for tool in started {
        let error = ErrorInfo::non_retryable("cancelled", "Tool call cancelled");
        if let Some(record) = tx.state.tool_calls.get_mut(&tool.call_id) {
            record.status = ToolCallStatus::Failed;
            record.error = Some(error.clone());
            record.finished_at = Some(tx.now);
        }
        let payload = EventPayload::ToolCallFailed(ToolCallFailedPayload {
            call_id: tool.call_id.to_string(),
            error: error_to_payload(&error),
        });
        tx.emit_event(payload);
        let ctx = CloseToolContext {
            bot_id: tx.inner.bot_id.clone(),
            thread_id: tx.inner.id.clone(),
            tool_call: tool.clone(),
        };
        for hook in hooks.lifecycle_hooks() {
            if catch_unwind(AssertUnwindSafe(|| {
                hook.on_close_tool(&ctx, tx, tx.inner.deps.host.as_ref())
            }))
            .is_err()
            {
                tx.state
                    .hook_diagnostics
                    .push("lifecycle.on_close_tool panicked; ignored".to_owned());
            }
        }
        let message_id = tx.next_message_id();
        let message = tool_result_message(
            message_id,
            &tx.inner.id,
            &tool.tool_name,
            &tool.call_id,
            "Tool call cancelled",
            true,
            tx.now,
        );
        tx.append_message(message)?;
        closed_calls.push(tool);
    }
    let ctx = CloseRemainingContext {
        bot_id: tx.inner.bot_id.clone(),
        thread_id: tx.inner.id.clone(),
        closed_calls,
    };
    for hook in hooks.lifecycle_hooks() {
        if catch_unwind(AssertUnwindSafe(|| {
            hook.on_close_remaining(&ctx, tx, tx.inner.deps.host.as_ref())
        }))
        .is_err()
        {
            tx.state
                .hook_diagnostics
                .push("lifecycle.on_close_remaining panicked; ignored".to_owned());
        }
    }
    // Cancel active model tokens and close open model turns.
    for lease in tx.state.model_leases.values() {
        lease.cancellation.cancel();
    }
    for meta in tx.state.open_model_turns() {
        let error = ErrorInfo::non_retryable("cancelled", "Model request cancelled");
        let payload = EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: meta.turn_id.to_string(),
            trigger_message_id: meta.trigger_message_id.to_string(),
            reply_message_id: meta.reply_message_id.to_string(),
            error: error_to_payload(&error),
        });
        tx.emit_event(payload);
        tx.state.terminal_error = Some(TerminalErrorState {
            error,
            target_message_id: None,
        });
    }
    if _interrupt && let Some(step) = tx.state.step.take() {
        let payload = EventPayload::StepCheckpointed(StepCheckpointPayload {
            turn_id: step.turn_id.to_string(),
            reply_message_id: step.reply_message_id.to_string(),
            consumed_message_ids: step
                .consumed_message_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
        });
        tx.emit_event(payload);
    }
    Ok(())
}

impl ThreadState {
    fn started_tool_calls_list(&self) -> Vec<ToolCallRecord> {
        self.tool_start_order
            .iter()
            .filter_map(|id| self.tool_calls.get(id))
            .filter(|record| record.status == ToolCallStatus::Started)
            .cloned()
            .collect()
    }
}

fn collect_cancelled_open_turn_ids(tx: &ThreadTxn<'_>) -> Vec<String> {
    let mut ids = Vec::new();
    for meta in tx.state.turns.values() {
        if meta.model_requested {
            ids.push(meta.turn_id.to_string());
        }
    }
    if let Some(step) = &tx.state.step {
        ids.push(step.turn_id.to_string());
    }
    ids
}

fn consumed_ids_for_turn(tx: &ThreadTxn<'_>, message_ids: &[MessageId]) -> Vec<String> {
    let mut out = Vec::new();
    for id in message_ids {
        let Some(message) = tx.state.messages.iter().find(|message| message.id() == id) else {
            continue;
        };
        if message.item_type().is_some() {
            let text = id.to_string();
            if !out.contains(&text) {
                out.push(text);
            }
        }
    }
    out
}

fn turn_activity_seq(turn: &RestoredTurn) -> u64 {
    [
        turn.requested_seq,
        turn.responded_seq,
        turn.failed_seq,
        turn.checkpointed_seq,
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(0)
}

fn find_continuation_due_trigger(tx: &ThreadTxn<'_>, turns: &[RestoredTurn]) -> Option<MessageId> {
    let mut latest: Option<&RestoredTurn> = None;
    for turn in turns {
        let replace = match latest {
            None => true,
            Some(current) => {
                let a = (turn_activity_seq(turn), &turn.turn_id);
                let b = (turn_activity_seq(current), &current.turn_id);
                a > b
            }
        };
        if replace {
            latest = Some(turn);
        }
    }
    let turn = latest?;
    if turn.responded_seq.is_none() || turn.failed_seq.is_some() || turn.checkpointed_seq.is_none()
    {
        return None;
    }
    let activity = turn_activity_seq(turn);
    if let Some(resume_seq) = tx.state.resume_max_seqs.get(&turn.trigger_message_id)
        && *resume_seq > activity
    {
        return None;
    }
    if let Some(interrupt_seq) = tx.state.latest_interrupt_seq
        && interrupt_seq >= activity
    {
        return None;
    }
    let has_tool = tx
        .state
        .tool_calls
        .values()
        .any(|record| record.turn_id == turn.turn_id);
    if !has_tool {
        return None;
    }
    Some(turn.trigger_message_id.clone())
}

fn find_unconsumed_delivered_trigger(
    tx: &ThreadTxn<'_>,
    turns: &[RestoredTurn],
) -> Option<MessageId> {
    let consumed_checkpoints: BTreeSet<MessageId> = tx
        .state
        .restore_checkpoints
        .iter()
        .flat_map(|checkpoint| checkpoint.consumed_message_ids.iter().cloned())
        .collect();
    let mut messages: Vec<&Message> = tx.state.messages.iter().collect();
    messages.sort_by_key(|message| {
        std::cmp::Reverse(
            tx.state
                .message_first_seqs
                .get(message.id())
                .copied()
                .unwrap_or(0),
        )
    });
    for message in messages {
        if message.item_type().is_none() {
            continue;
        }
        let first_seq = tx
            .state
            .message_first_seqs
            .get(message.id())
            .copied()
            .unwrap_or(0);
        if !message.wake() && !tx.state.steer_changed.contains(message.id()) {
            continue;
        }
        if let Some(interrupt_seq) = tx.state.latest_interrupt_seq
            && first_seq <= interrupt_seq
        {
            continue;
        }
        if turns
            .iter()
            .any(|turn| &turn.trigger_message_id == message.id())
        {
            continue;
        }
        if turns
            .iter()
            .any(|turn| turn.message_ids.contains(message.id()))
            || consumed_checkpoints.contains(message.id())
        {
            continue;
        }
        if tx.state.resume_counts.contains_key(message.id()) {
            continue;
        }
        let is_restart_notice = message
            .metadata()
            .and_then(|metadata| serde_json::from_str::<Value>(metadata).ok())
            .and_then(|metadata| {
                metadata
                    .get("notice")
                    .and_then(Value::as_str)
                    .map(|notice| notice == "restart")
            })
            .unwrap_or(false);
        if is_restart_notice {
            continue;
        }
        return Some(message.id().clone());
    }
    None
}

fn build_projection(
    tx: &ThreadTxn<'_>,
    context_contributions: &[Message],
) -> Result<Vec<Message>, ThreadError> {
    let mut projected = tx.state.messages.clone();
    if let Some(terminal) = &tx.state.terminal_error
        && let Some(target) = &terminal.target_message_id
        && let Some(message) = projected.iter_mut().find(|message| message.id() == target)
    {
        let mut content = message.content().to_vec();
        content.push(ContentBlock::text(
            render_error_context(&terminal.error),
            Provenance::System,
        ));
        let mut cloned = Message::from_parts(
            message.id().clone(),
            message.thread_id().clone(),
            message.item_type(),
            message.source().clone(),
            content,
            message.wake(),
            message.dedup_key().to_owned(),
            message.metadata().map(str::to_owned),
            message.created_at(),
        );
        if message.metadata().is_none() {
            cloned = cloned.with_metadata(None);
        }
        *message = cloned;
    }
    projected.extend(context_contributions.iter().cloned());
    let hooks = tx
        .inner
        .deps
        .hooks
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    let specs = hooks.tool_specs(&tx.inner.id);
    let mut referenced: BTreeSet<String> = BTreeSet::new();
    for message in &tx.state.messages {
        for block in message.content() {
            if let ContentBlock::ToolCall { name, .. } = block {
                referenced.insert(name.clone());
            }
        }
    }
    for record in tx.state.tool_calls.values() {
        referenced.insert(record.tool_name.clone());
    }
    for hook in hooks.tool_hooks() {
        if let Ok(names) = catch_unwind(AssertUnwindSafe(|| {
            hook.historical_tool_names(&tx.inner.id)
        })) {
            for name in names {
                referenced.insert(name);
            }
        }
    }
    let missing: Vec<String> = referenced
        .into_iter()
        .filter(|name| !specs.contains_key(name))
        .collect();
    if !missing.is_empty() {
        let body = serde_json::to_string(&json!({
            "message": TOOL_UNAVAILABLE_MESSAGE,
            "tools": missing,
        }))
        .expect("serializing tool unavailable notice cannot fail");
        let text = format!("<agos_tool_unavailable>{body}</agos_tool_unavailable>");
        let id = MessageId::parse("msg_00000000-0000-7000-8000-000000000001")
            .expect("fixed projection message id is valid");
        projected.push(Message::new(
            id,
            tx.inner.id.clone(),
            MessageSource::System,
            vec![ContentBlock::text(text, Provenance::System)],
            false,
            "agos_tool_unavailable",
            tx.now,
        ));
    }
    Ok(projected)
}

fn render_error_context(error: &ErrorInfo) -> String {
    let body = serde_json::to_string(&json!({
        "agos_code": error.agos_code,
        "message": error.message,
        "retryable": false,
    }))
    .expect("serializing error context cannot fail");
    format!("<agos_error_context>{body}</agos_error_context>")
}

#[derive(Default)]
struct RawToolCallAccumulator {
    provider_call_id: Option<String>,
    name: Option<String>,
    arguments: String,
}

enum ModelWorkerOutcome {
    Completed {
        request_id: RequestId,
        turn_id: TurnId,
        finish_reason: FinishReason,
        usage: Option<Value>,
        text: String,
        tool_calls: Vec<RawToolCallAccumulator>,
        block_started: bool,
    },
    Failed {
        request_id: RequestId,
        turn_id: TurnId,
        error: ModelError,
        panicked: bool,
    },
}

fn run_model_worker(
    thread: Thread,
    driver: Arc<dyn ModelDriver>,
    request: ModelRequest,
    request_id: RequestId,
    turn_id: TurnId,
    token: CancellationToken,
    _meta: TurnMeta,
) {
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if token.is_cancelled() {
            return ModelWorkerOutcome::Failed {
                request_id,
                turn_id: turn_id.clone(),
                error: ModelError::cancelled(),
                panicked: false,
            };
        }
        let mut stream = match driver.stream(request) {
            Ok(stream) => stream,
            Err(error) => {
                return ModelWorkerOutcome::Failed {
                    request_id,
                    turn_id: turn_id.clone(),
                    error,
                    panicked: false,
                };
            }
        };
        let mut text = String::new();
        let mut tool_calls: BTreeMap<u32, RawToolCallAccumulator> = BTreeMap::new();
        let mut block_started = false;
        loop {
            if token.is_cancelled() {
                return ModelWorkerOutcome::Failed {
                    request_id,
                    turn_id: turn_id.clone(),
                    error: ModelError::cancelled(),
                    panicked: false,
                };
            }
            let event = match stream.next_event() {
                Some(event) => event,
                None => {
                    return ModelWorkerOutcome::Failed {
                        request_id,
                        turn_id: turn_id.clone(),
                        error: ModelError::failed("model stream ended without a terminal event"),
                        panicked: false,
                    };
                }
            };
            if token.is_cancelled() {
                return ModelWorkerOutcome::Failed {
                    request_id,
                    turn_id: turn_id.clone(),
                    error: ModelError::cancelled(),
                    panicked: false,
                };
            }
            match event {
                ModelEvent::TextDelta { delta } => {
                    block_started = true;
                    text.push_str(&delta);
                    thread.on_model_stream_text(request_id, turn_id.clone(), delta);
                }
                ModelEvent::ReasoningDelta { .. } => {}
                ModelEvent::ToolCallDelta(delta) => {
                    accumulate_tool_delta(&mut tool_calls, delta);
                }
                ModelEvent::Completed {
                    finish_reason,
                    usage,
                } => {
                    return ModelWorkerOutcome::Completed {
                        request_id,
                        turn_id: turn_id.clone(),
                        finish_reason,
                        usage,
                        text,
                        tool_calls: tool_calls.into_values().collect(),
                        block_started,
                    };
                }
                ModelEvent::Error(error) => {
                    return ModelWorkerOutcome::Failed {
                        request_id,
                        turn_id: turn_id.clone(),
                        error,
                        panicked: false,
                    };
                }
                _ => {}
            }
        }
    }));
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(_) => ModelWorkerOutcome::Failed {
            request_id,
            turn_id,
            error: ModelError::driver("model driver panicked"),
            panicked: true,
        },
    };
    thread.submit_model_outcome(outcome);
}

fn accumulate_tool_delta(
    accumulators: &mut BTreeMap<u32, RawToolCallAccumulator>,
    delta: ToolCallDelta,
) {
    let entry = accumulators.entry(delta.index).or_default();
    if entry.provider_call_id.is_none() {
        entry.provider_call_id = delta.call_id;
    }
    if entry.name.is_none() {
        entry.name = delta.name;
    }
    entry.arguments.push_str(&delta.arguments_delta);
}

fn map_scheduler(error: SchedulerError) -> ThreadError {
    match error {
        SchedulerError::InvalidConfig(message) => ThreadError::InvalidInput(message),
        SchedulerError::BotAlreadyExists(_) | SchedulerError::ThreadAlreadyExists(_) => {
            ThreadError::Conflict(error.to_string())
        }
        SchedulerError::UnknownBot(bot_id) => {
            ThreadError::Unavailable(format!("unknown bot {bot_id}"))
        }
        SchedulerError::UnknownThread(thread_id) => {
            ThreadError::Unavailable(format!("unknown thread {thread_id}"))
        }
        SchedulerError::QuotaExceeded { max_queued_turns } => {
            ThreadError::QuotaExceeded { max_queued_turns }
        }
        SchedulerError::PriorityHigherThanParent { .. } => {
            ThreadError::InvalidInput(error.to_string())
        }
        other => ThreadError::Conflict(other.to_string()),
    }
}

impl HookHost for () {
    fn spawn_blocking(&self, _name: String, _task: Box<dyn FnOnce() + Send + 'static>) {}
    fn thread(&self, _thread_id: &ThreadId) -> Option<Arc<Thread>> {
        None
    }
    fn create_child_thread(
        &self,
        _parent_thread_id: &ThreadId,
        _title: Option<String>,
        _priority: Option<u8>,
    ) -> Result<Arc<Thread>, String> {
        Err("hook host unavailable".to_owned())
    }
    fn fork_thread(
        &self,
        _source_thread_id: &ThreadId,
        _title: Option<String>,
        _priority: Option<u8>,
    ) -> Result<Arc<Thread>, String> {
        Err("hook host unavailable".to_owned())
    }
    fn schedule_timer(&self, _key: crate::hooks::ThreadTimerKey, _deadline_ms: u64) {}
    fn cancel_timer(&self, _key: &crate::hooks::ThreadTimerKey) {}
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(0)
    }
    fn ids(&self) -> IdSource {
        IdSource::new(Box::new(agos_domain::DeterministicIdGenerator::new(0)))
    }
    fn driver_name(&self) -> String {
        "none".to_owned()
    }
    fn model_name(&self) -> String {
        "none".to_owned()
    }
}
