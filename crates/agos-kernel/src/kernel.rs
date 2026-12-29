//! M1 single-turn kernel loop: inbox consumption, context assembly, model
//! invocation, Step commit, and turn event emission.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/protocol.md

use crate::clock::Clock;
use crate::error::KernelError;
use crate::event::{ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener, TurnFailure};
use crate::port::{NoopPreRetrieval, PreRetrievalHook, PreRetrievalSnapshot};
use agos_domain::{
    Bot, BotId, ContentBlock, DeliveryMode, FinishReason, IdGenerator, InboxItem, InboxItemType,
    Message, MessageId, MessageSource, Provenance, Thread, ThreadId, ThreadStatus, Timestamp,
    TurnId,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelRequest};
use agos_storage::{
    EventEnvelope, EventQuery, ModelFailedError, ModelFailedRecord, ModelRequestRecord,
    ModelResponseCommit, RebuildReport, Storage,
};
use serde_json::Value;
use std::sync::{Arc, Mutex, MutexGuard};

/// Configuration and injected ports used to construct a [`Kernel`].
pub struct KernelConfig {
    /// Storage engine holding the event log and derived projections.
    pub storage: Storage,
    /// Model driver boundary used for every model request.
    pub driver: Arc<dyn ModelDriver>,
    /// Injected clock used for all timestamps.
    pub clock: Arc<dyn Clock>,
    /// Injected deterministic identifier generator.
    pub id_generator: Box<dyn IdGenerator + Send>,
    /// Replaceable pre-retrieval extension point (M1 defaults to no-op).
    pub pre_retrieval: Arc<dyn PreRetrievalHook>,
}

impl KernelConfig {
    /// Construct a configuration with the M1 no-op pre-retrieval hook.
    pub fn new(
        storage: Storage,
        driver: Arc<dyn ModelDriver>,
        clock: Arc<dyn Clock>,
        id_generator: Box<dyn IdGenerator + Send>,
    ) -> Self {
        Self {
            storage,
            driver,
            clock,
            id_generator,
            pre_retrieval: Arc::new(NoopPreRetrieval),
        }
    }

    /// Replace the pre-retrieval extension point.
    pub fn with_pre_retrieval(mut self, pre_retrieval: Arc<dyn PreRetrievalHook>) -> Self {
        self.pre_retrieval = pre_retrieval;
        self
    }
}

/// Request to enqueue a new Message into a Thread's durable inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendMessageRequest {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Mandatory Message source.
    pub source: MessageSource,
    /// Content blocks with server-stamped provenance.
    pub content: Vec<ContentBlock>,
    /// Whether delivery wakes the target Thread (defaults to `true`).
    pub wake: bool,
    /// Optional deduplication key; defaults to the new Message id.
    pub dedup_key: Option<String>,
}

impl SendMessageRequest {
    /// Construct a waking send request with no explicit dedup key.
    pub fn new(thread_id: ThreadId, source: MessageSource, content: Vec<ContentBlock>) -> Self {
        Self {
            thread_id,
            source,
            content,
            wake: true,
            dedup_key: None,
        }
    }

    /// Set the wake flag.
    pub fn with_wake(mut self, wake: bool) -> Self {
        self.wake = wake;
        self
    }

    /// Set the deduplication key.
    pub fn with_dedup_key(mut self, dedup_key: impl Into<String>) -> Self {
        self.dedup_key = Some(dedup_key.into());
        self
    }
}

/// Outcome of enqueueing a Message into the durable inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendMessageOutcome {
    /// Newly enqueued Message or the original Message for a duplicate dedup key.
    pub message: Message,
    /// True when the send matched an existing `(thread_id, dedup_key)`.
    pub deduplicated: bool,
}

/// Consistent read view of a Thread and its committed canonical history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSnapshot {
    /// Thread entity.
    pub thread: Thread,
    /// Committed canonical history messages in append order.
    pub messages: Vec<Message>,
}

/// Result of one wake execution attempt on a Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeOutcome {
    /// No pending waking message existed; no model request was made.
    Idle,
    /// A turn completed and its authoritative Step was committed.
    Completed {
        /// Turn identifier.
        turn_id: TurnId,
        /// Message that triggered this wake turn.
        trigger_message_id: MessageId,
        /// Reply Message identifier.
        reply_message_id: MessageId,
        /// Persisted authoritative reply Message.
        message: Message,
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage data.
        usage: Option<Value>,
    },
    /// A model call failed without producing a valid completion response.
    Failed {
        /// Turn identifier.
        turn_id: TurnId,
        /// Message that triggered this wake turn.
        trigger_message_id: MessageId,
        /// Normalized failure details.
        error: TurnFailure,
    },
}

/// Agos kernel composition root for the M1 single-turn closed loop.
pub struct Kernel {
    storage: Storage,
    driver: Arc<dyn ModelDriver>,
    clock: Arc<dyn Clock>,
    ids: Mutex<Box<dyn IdGenerator + Send>>,
    pre_retrieval: Arc<dyn PreRetrievalHook>,
    listeners: Mutex<Vec<Arc<dyn TurnEventListener>>>,
    model_flight: Mutex<()>,
}

impl Kernel {
    /// Construct a kernel from storage and injected ports.
    pub fn new(config: KernelConfig) -> Self {
        Self {
            storage: config.storage,
            driver: config.driver,
            clock: config.clock,
            ids: Mutex::new(config.id_generator),
            pre_retrieval: config.pre_retrieval,
            listeners: Mutex::new(Vec::new()),
            model_flight: Mutex::new(()),
        }
    }

    /// Borrow the underlying storage for read/query composition.
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Register a turn event listener invoked synchronously in emission order.
    ///
    /// Listeners run while the wake turn holds the single-flight guard. They
    /// MUST NOT synchronously re-enter [`Kernel::run_wake_turn`] or
    /// [`Kernel::rebuild_projections`] on the same `Kernel` (that would
    /// deadlock on the non-reentrant guard); defer the call or run it on
    /// another thread instead.
    pub fn add_turn_listener(&self, listener: Arc<dyn TurnEventListener>) {
        lock_or_recover(&self.listeners).push(listener);
    }

    /// Clear all derived projections and replay the event log to rebuild them.
    ///
    /// Waits for any in-flight wake turn to finish. MUST NOT be called
    /// synchronously from a [`PreRetrievalHook`] or [`TurnEventListener`] on
    /// the same `Kernel` while a wake turn is running.
    pub fn rebuild_projections(&self) -> Result<RebuildReport, KernelError> {
        let _flight = lock_or_recover(&self.model_flight);
        Ok(self.storage.rebuild_projections()?)
    }

    /// Read committed events matching `query` in ascending global `seq` order.
    pub fn read_events(&self, query: &EventQuery) -> Result<Vec<EventEnvelope>, KernelError> {
        Ok(self.storage.read_events(query)?)
    }

    /// Create a Bot, stamping its identifier and creation time.
    pub fn create_bot(&self, name: Option<String>) -> Result<Bot, KernelError> {
        let bot = Bot::new(self.next_bot_id(), name, self.clock.now());
        self.storage.create_bot(&bot)?;
        Ok(bot)
    }

    /// Look up a Bot by identifier.
    pub fn get_bot(&self, bot_id: &BotId) -> Result<Option<Bot>, KernelError> {
        Ok(self.storage.get_bot(bot_id)?)
    }

    /// Create a Thread within a Bot, stamping its identifier and creation time.
    pub fn create_thread(
        &self,
        bot_id: &BotId,
        title: Option<String>,
    ) -> Result<Thread, KernelError> {
        let bot = self
            .storage
            .get_bot(bot_id)?
            .ok_or_else(|| KernelError::NotFound {
                entity: "bot",
                id: bot_id.to_string(),
            })?;
        let thread = Thread::from_parts(
            self.next_thread_id(),
            bot_id.clone(),
            title,
            None,
            bot.priority(),
            ThreadStatus::Active,
            self.clock.now(),
        );
        self.storage.create_thread(&thread)?;
        Ok(thread)
    }

    /// Look up a Thread by identifier.
    pub fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<Thread>, KernelError> {
        Ok(self.storage.get_thread(thread_id)?)
    }

    /// Load a Thread together with its committed canonical history.
    pub fn thread_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<ThreadSnapshot>, KernelError> {
        let Some(thread) = self.storage.get_thread(thread_id)? else {
            return Ok(None);
        };
        let messages = self.storage.thread_history(thread_id)?;
        Ok(Some(ThreadSnapshot { thread, messages }))
    }

    /// Load the committed canonical history for a Thread.
    pub fn thread_history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, KernelError> {
        Ok(self.storage.thread_history(thread_id)?)
    }

    /// Enqueue a Message into the durable inbox; does not execute a turn.
    pub fn send_message(
        &self,
        request: SendMessageRequest,
    ) -> Result<SendMessageOutcome, KernelError> {
        for (index, block) in request.content.iter().enumerate() {
            if !matches!(block, ContentBlock::Text { .. }) {
                return Err(KernelError::InvalidInput(format!(
                    "content block {index} is not a supported M1 text block"
                )));
            }
        }
        let message_id = self.next_message_id();
        let dedup_key = request
            .dedup_key
            .unwrap_or_else(|| message_id.as_str().to_owned());
        let item = InboxItem::new(
            message_id,
            InboxItemType::User,
            DeliveryMode::Steer,
            request.wake,
            request.source,
            request.content,
            dedup_key,
            None,
            self.clock.now(),
        );
        let outcome = self.storage.enqueue_inbox(&request.thread_id, item)?;
        Ok(SendMessageOutcome {
            message: outcome.message,
            deduplicated: outcome.deduplicated,
        })
    }

    /// Execute at most one wake turn for `thread_id`.
    ///
    /// The kernel picks the first pending `wake = true` inbox message as the
    /// trigger and consumes all pending messages in enqueue order up to and
    /// including that trigger. When no waking message is pending, returns
    /// [`WakeOutcome::Idle`] without calling the model driver.
    ///
    /// Concurrent callers serialize on the M1 single-flight guard: at most one
    /// model request is in flight at any moment, and later callers wait for the
    /// previous turn to finish before checking the inbox.
    ///
    /// The single-flight guard is held across the pre-retrieval hook, the model
    /// request and stream consumption, persistence, and synchronous turn event
    /// listener callbacks. Hooks and listeners MUST NOT synchronously re-enter
    /// [`Kernel::run_wake_turn`] or [`Kernel::rebuild_projections`] on the same
    /// `Kernel`; defer the operation or run it on another thread.
    pub fn run_wake_turn(&self, thread_id: &ThreadId) -> Result<WakeOutcome, KernelError> {
        let _flight = lock_or_recover(&self.model_flight);
        self.require_thread(thread_id)?;

        let pending = self.storage.inbox_pending(thread_id)?;
        let Some(trigger_index) = pending.iter().position(|entry| entry.item.wake) else {
            return Ok(WakeOutcome::Idle);
        };
        let batch_ids: Vec<MessageId> = pending[..=trigger_index]
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect();
        let trigger_message_id = batch_ids
            .last()
            .expect("trigger index always selects at least one message")
            .clone();
        let delivery = self
            .storage
            .deliver_inbox_batch(thread_id, &batch_ids, self.clock.now())?;
        let context = self.storage.thread_history(thread_id)?;
        let _ = delivery;

        let turn_id = self.next_turn_id();
        let reply_message_id = self.next_message_id();

        self.pre_retrieval.pre_retrieve(PreRetrievalSnapshot {
            thread_id,
            turn_id: &turn_id,
            trigger_message_id: &trigger_message_id,
            messages: &context,
        });

        let message_ids = context
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>();
        // INV-PERSIST-1: model.requested must commit successfully before
        // turn.started makes the turn observable.
        let request_event = self.storage.record_model_request(ModelRequestRecord {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            trigger_message_id: trigger_message_id.clone(),
            reply_message_id: reply_message_id.clone(),
            message_ids,
            created_at: self.clock.now(),
        })?;
        let request_seq = request_event.seq;

        self.emit_turn(
            thread_id,
            request_seq,
            TurnEvent::Started {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger_message_id.clone(),
                reply_message_id: reply_message_id.clone(),
            },
        );

        let request = ModelRequest::new(context);
        let mut stream = match self.driver.stream(request) {
            Ok(stream) => stream,
            Err(error) => {
                return self.fail_turn(
                    thread_id,
                    &turn_id,
                    &trigger_message_id,
                    &reply_message_id,
                    error,
                );
            }
        };

        let mut block_started = false;
        let mut text = String::new();
        let (finish_reason, usage) = loop {
            let Some(event) = stream.next_event() else {
                return self.fail_turn(
                    thread_id,
                    &turn_id,
                    &trigger_message_id,
                    &reply_message_id,
                    ModelError::failed("model stream ended without a terminal event"),
                );
            };
            match event {
                ModelEvent::TextDelta { delta } => {
                    if !block_started {
                        block_started = true;
                        // INV-PROTO-4: ephemeral block events reuse the turn's
                        // model.requested high-water seq and occupy no new seq.
                        self.emit_turn(
                            thread_id,
                            request_seq,
                            TurnEvent::BlockStarted {
                                turn_id: turn_id.clone(),
                                reply_message_id: reply_message_id.clone(),
                                block_index: 0,
                                block_type: TurnBlockType::Text,
                            },
                        );
                    }
                    text.push_str(&delta);
                    self.emit_turn(
                        thread_id,
                        request_seq,
                        TurnEvent::TextDelta {
                            turn_id: turn_id.clone(),
                            reply_message_id: reply_message_id.clone(),
                            block_index: 0,
                            delta,
                        },
                    );
                }
                ModelEvent::ReasoningDelta { .. } => {}
                ModelEvent::ToolCallDelta(_) => {}
                ModelEvent::Completed {
                    finish_reason,
                    usage,
                } => break (finish_reason, usage),
                ModelEvent::Error(error) => {
                    return self.fail_turn(
                        thread_id,
                        &turn_id,
                        &trigger_message_id,
                        &reply_message_id,
                        error,
                    );
                }
                _ => {}
            }
        };

        let provenance = Provenance::Model {
            driver: self.driver.driver_name().to_owned(),
            model: self.driver.model_name().to_owned(),
        };
        let content = if block_started {
            vec![ContentBlock::text(text, provenance)]
        } else {
            Vec::new()
        };
        let committed_at: Timestamp = self.clock.now();
        let reply = Message::new(
            reply_message_id.clone(),
            thread_id.clone(),
            MessageSource::Model,
            content,
            false,
            reply_message_id.as_str().to_owned(),
            committed_at,
        );
        let commit = self.storage.commit_model_response(ModelResponseCommit {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            reply: reply.clone(),
            finish_reason,
            usage: usage.clone(),
            tool_calls: Vec::new(),
            consumed_message_ids: batch_ids,
            created_at: committed_at,
        })?;

        // INV-PROTO-6/7: completion is emitted only after the authoritative
        // reply Message and Step checkpoint commit.
        self.emit_turn(
            thread_id,
            commit.model_responded.seq,
            TurnEvent::Completed {
                turn_id: turn_id.clone(),
                reply_message_id: reply_message_id.clone(),
                message: reply.clone(),
                finish_reason,
                usage: usage.clone(),
            },
        );
        Ok(WakeOutcome::Completed {
            turn_id,
            trigger_message_id,
            reply_message_id,
            message: reply,
            finish_reason,
            usage,
        })
    }

    fn fail_turn(
        &self,
        thread_id: &ThreadId,
        turn_id: &TurnId,
        trigger_message_id: &MessageId,
        reply_message_id: &MessageId,
        error: ModelError,
    ) -> Result<WakeOutcome, KernelError> {
        // M2 persisted terminal model failures always carry retryable=false;
        // retryable failures belong to in-memory retry handling (scheduler WP).
        let mut failure = TurnFailure::from_model_error(&error);
        failure.retryable = false;
        // INV-PERSIST-1: model.failed must commit to the event log before the
        // failure becomes observable through turn.failed.
        let failed_event = self.storage.record_model_failed(ModelFailedRecord {
            thread_id: thread_id.clone(),
            turn_id: turn_id.clone(),
            trigger_message_id: trigger_message_id.clone(),
            reply_message_id: reply_message_id.clone(),
            error: ModelFailedError {
                agos_code: failure.agos_code.clone(),
                message: failure.message.clone(),
                retryable: failure.retryable,
            },
            created_at: self.clock.now(),
        })?;
        self.emit_turn(
            thread_id,
            failed_event.seq,
            TurnEvent::Failed {
                turn_id: turn_id.clone(),
                error: failure.clone(),
            },
        );
        Ok(WakeOutcome::Failed {
            turn_id: turn_id.clone(),
            trigger_message_id: trigger_message_id.clone(),
            error: failure,
        })
    }

    fn emit_turn(&self, thread_id: &ThreadId, event_seq: u64, event: TurnEvent) {
        let envelope = ThreadTurnEvent {
            thread_id: thread_id.clone(),
            event_seq,
            event,
        };
        let listeners = lock_or_recover(&self.listeners).clone();
        for listener in listeners {
            listener.on_turn_event(&envelope);
        }
    }

    fn require_thread(&self, thread_id: &ThreadId) -> Result<(), KernelError> {
        if self.storage.get_thread(thread_id)?.is_none() {
            return Err(KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            });
        }
        Ok(())
    }

    fn next_bot_id(&self) -> BotId {
        lock_or_recover(&self.ids).next_bot_id()
    }

    fn next_thread_id(&self) -> ThreadId {
        lock_or_recover(&self.ids).next_thread_id()
    }

    fn next_message_id(&self) -> MessageId {
        lock_or_recover(&self.ids).next_message_id()
    }

    fn next_turn_id(&self) -> TurnId {
        lock_or_recover(&self.ids).next_turn_id()
    }
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::SystemClock;
    use crate::event::{ThreadTurnEvent, TurnEventListener};
    use agos_domain::{DeterministicIdGenerator, IdGenerator};
    use agos_model::{MockDriver, MockScript};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailedListener(AtomicUsize);

    impl TurnEventListener for FailedListener {
        fn on_turn_event(&self, event: &ThreadTurnEvent) {
            if matches!(event.event, TurnEvent::Failed { .. }) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[test]
    fn fail_turn_returns_storage_error_without_emitting_unpersisted_turn_failed() {
        // INV-PERSIST-1: turn.failed must not be emitted when model.failed
        // persistence fails.
        let kernel = Kernel::new(KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            Arc::new(MockDriver::new(MockScript::new(Vec::new()))),
            Arc::new(SystemClock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        ));
        let listener = Arc::new(FailedListener(AtomicUsize::new(0)));
        kernel.add_turn_listener(listener.clone());

        let mut ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let thread_id = ids.next_thread_id();
        let turn_id = ids.next_turn_id();
        let trigger_message_id = ids.next_message_id();
        let reply_message_id = ids.next_message_id();
        let result = kernel.fail_turn(
            &thread_id,
            &turn_id,
            &trigger_message_id,
            &reply_message_id,
            ModelError::failed("boom"),
        );
        assert!(matches!(
            result,
            Err(KernelError::NotFound {
                entity: "thread",
                ..
            })
        ));
        assert_eq!(listener.0.load(Ordering::SeqCst), 0);
        assert!(
            kernel
                .read_events(&EventQuery::default())
                .expect("events")
                .is_empty()
        );
    }
}
