//! SQLite WAL storage engine, event log, derived projections, inbox,
//! tool/Job ledgers, lifecycle, fork, and recovery APIs.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use crate::event::{EventQuery, NewEvent, StoredEvent, parse_event_kind};
use crate::migrations;
use crate::payload::{
    self, ErrorPayloadCodec, InboxItemPayloadCodec, MessagePayloadCodec, PayloadPartCodec,
    value_to_json,
};
use crate::projection::{
    apply_projection, effective_dedup_key_string, u64_from_i64, u64_to_i64,
    validate_global_invariants, validate_transaction_invariants,
};
use crate::view::*;
use agos_domain::events::{
    BotCreatedPayload, BotDeletedPayload, ContentBlockPayload, DeliveryPayload, ErrorPayload,
    EventKind, ExecutionInterruptedPayload, InboxCancelReasonPayload, InboxCancelledPayload,
    InboxDeliveredPayload, InboxDeliveryChangedPayload, InboxEnqueuedPayload, InboxItemPayload,
    ItemTypePayload, JobBackgroundedPayload, JobCompletedPayload, JobCompletedStatusPayload,
    JobStartedPayload, JobTypePayload, JobWaitConsumedPayload, MessagePayload, ModelFailedPayload,
    ModelRequestPayload, ModelResponsePayload, ReferencedBackgroundJobPayload,
    StepCheckpointPayload, ThreadCreatedPayload, ThreadForkedBoundaryPayload,
    ThreadForkedCopiedPayload, ThreadForkedPayload, ThreadTombstonePayload,
    TombstoneCauseKindPayload, TombstoneCausePayload, TombstoneOperationPayload,
    ToolCallCompletedPayload, ToolCallFailedPayload, ToolCallStartedPayload,
    ToolCompletedStatusPayload, TurnResumedPayload,
};
use agos_domain::{
    Bot, BotId, BotStatus, ContentBlock, CopiedFrom, DeliveryMode, ErrorInfo, EventEnvelope,
    FinishReason, IdGenerator, InboxItem, InboxItemType, JobStatus, JobType, Message, MessageId,
    MessageItemType, MessageSource, NotificationState, Provenance, Thread, ThreadId, ThreadStatus,
    Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Single-writer SQLite storage for the global event log and derived views.
#[derive(Debug, Clone)]
pub struct Storage {
    conn: Arc<Mutex<Connection>>,
    fault: Arc<Mutex<Option<InjectedFault>>>,
}

#[derive(Debug)]
struct InjectedFault {
    operation: String,
    remaining: usize,
}

impl Storage {
    /// Open or create a storage database at `path`, apply WAL settings, and migrate.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let conn = Connection::open(path)?;
        Self::from_connection(conn)
    }

    /// Open a fresh in-memory storage database (used for deterministic unit tests).
    pub fn open_in_memory() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        Self::from_connection(conn)
    }

    fn from_connection(mut conn: Connection) -> Result<Self, StorageError> {
        conn.busy_timeout(Duration::from_millis(5_000))?;
        conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON;")?;
        migrations::migrate(&mut conn)?;
        let _mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        conn.execute_batch("PRAGMA synchronous = FULL;")?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            fault: Arc::new(Mutex::new(None)),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.conn.lock().map_err(|_| StorageError::LockPoisoned)
    }

    /// Test-only fault injection hook: fail the next call to `operation`.
    #[doc(hidden)]
    pub fn inject_fault(&self, operation: &str) {
        self.inject_fault_nth(operation, 0);
    }

    /// Test-only fault injection hook: fail the `(skip + 1)`-th call to `operation`.
    #[doc(hidden)]
    pub fn inject_fault_nth(&self, operation: &str, skip: usize) {
        *self
            .fault
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(InjectedFault {
            operation: operation.to_owned(),
            remaining: skip.saturating_add(1),
        });
    }

    /// Test-only query: whether a fault for `operation` is still pending.
    #[doc(hidden)]
    pub fn fault_pending(&self, operation: &str) -> bool {
        self.fault
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|fault| fault.operation == operation)
    }

    fn check_fault(&self, operation: &str) -> Result<(), StorageError> {
        let mut guard = self
            .fault
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(fault) = guard.as_mut() else {
            return Ok(());
        };
        if fault.operation != operation {
            return Ok(());
        }
        if fault.remaining > 1 {
            fault.remaining -= 1;
            return Ok(());
        }
        *guard = None;
        Err(StorageError::InvalidArgument(format!(
            "injected storage fault at {operation}"
        )))
    }

    /// Current database schema version.
    pub fn schema_version(&self) -> Result<u32, StorageError> {
        let guard = self.lock()?;
        migrations::schema_version(&guard)
    }

    /// Report effective journal mode and synchronous pragma values.
    pub fn pragmas(&self) -> Result<StoragePragmas, StorageError> {
        let guard = self.lock()?;
        let journal_mode: String = guard.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        let synchronous: i64 = guard.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        let recursive_triggers: i64 =
            guard.query_row("PRAGMA recursive_triggers", [], |row| row.get(0))?;
        Ok(StoragePragmas {
            journal_mode,
            synchronous,
            recursive_triggers,
        })
    }

    /// Global sequence number of the latest committed event, or `0` when empty.
    pub fn last_seq(&self) -> Result<u64, StorageError> {
        let guard = self.lock()?;
        last_seq_conn(&guard)
    }

    /// Append one validated event and atomically apply its projection.
    pub fn append_event(&self, event: NewEvent) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let envelope = append_event_tx(&tx, event)?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(envelope)
    }

    /// Persist one durable Thread event batch in a single SQLite transaction.
    ///
    /// Storage owns its internal global `seq` only; Thread-local `thread_seq`
    /// is stream-only ordering and is intentionally ignored here. Ephemeral
    /// events are filtered out. A failed batch rolls back and returns an error
    /// for the caller to treat as best-effort diagnostics.
    pub fn append_domain_batch(
        &self,
        batch: &agos_domain::ThreadEventBatch,
    ) -> Result<(), StorageError> {
        self.check_fault("append_domain_batch")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        for event in &batch.events {
            if event.kind.is_ephemeral() {
                continue;
            }
            let payload = serde_json::to_value(&event.payload)?;
            append_event_tx(
                &tx,
                NewEvent {
                    kind: event.kind,
                    bot_id: event.bot_id.clone(),
                    thread_id: event.thread_id.clone(),
                    payload,
                    created_at: event.created_at,
                    copied_from: event.copied_from.clone(),
                },
            )?;
        }
        crate::projection::validate_stream_batch_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(())
    }

    /// Best-effort persistence for a non-Thread global event (bot.created/deleted).
    pub fn append_best_effort_event(&self, event: NewEvent) -> Result<(), StorageError> {
        self.check_fault("append_best_effort_event")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        append_event_tx(&tx, event)?;
        crate::projection::validate_stream_batch_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(())
    }

    /// Read committed events matching `query` in ascending global `seq` order.
    pub fn read_events(&self, query: &EventQuery) -> Result<Vec<StoredEvent>, StorageError> {
        let guard = self.lock()?;
        read_events_with_conn(&guard, query)
    }

    /// Read one committed event by global `seq`.
    pub fn get_event(&self, seq: u64) -> Result<Option<StoredEvent>, StorageError> {
        let seq_i64 = u64_to_i64(seq)?;
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT seq, kind, bot_id, thread_id, payload, created_at,
                        copied_from_source_thread_id, copied_from_source_seq
                 FROM event_log WHERE seq = ?1",
                params![seq_i64],
                raw_event_row,
            )
            .optional()?;
        row.map(decode_event_row).transpose()
    }

    /// Append `bot.created` for a caller-constructed Bot.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn create_bot(&self, bot: &Bot) -> Result<StoredEvent, StorageError> {
        // TODO(M3): atomically create the Bot's unique maintainer Thread
        // when the memory subsystem lands; M2 records bot.created only.
        if bot.status() != BotStatus::Active {
            return Err(StorageError::InvalidArgument(
                "new Bot must have active status".to_owned(),
            ));
        }
        let payload = payload_value(&BotCreatedPayload {
            name: bot.name().map(str::to_owned),
            priority: bot.priority(),
        })?;
        self.append_event(NewEvent::new(
            EventKind::BotCreated,
            bot.id().clone(),
            None,
            payload,
            bot.created_at(),
        ))
    }

    /// Load a Bot from the derived view.
    pub fn get_bot(&self, bot_id: &BotId) -> Result<Option<Bot>, StorageError> {
        let guard = self.lock()?;
        load_bot(&guard, bot_id)
    }

    /// List all Bots in creation order.
    pub fn list_bots(&self) -> Result<Vec<Bot>, StorageError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT id, name, priority, status, created_at FROM bots ORDER BY created_seq ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        let raw = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        raw.into_iter().map(decode_bot_row).collect()
    }

    /// Append `thread.created` for a caller-constructed Thread.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn create_thread(&self, thread: &Thread) -> Result<StoredEvent, StorageError> {
        self.check_fault("create_thread")?;
        if thread.status() != ThreadStatus::Active {
            return Err(StorageError::InvalidArgument(
                "new Thread must have active status".to_owned(),
            ));
        }
        let payload = payload_value(&ThreadCreatedPayload {
            title: thread.title().map(str::to_owned),
            parent_thread_id: thread.parent_thread_id().map(ToString::to_string),
            priority: thread.priority(),
        })?;
        self.append_event(NewEvent::new(
            EventKind::ThreadCreated,
            thread.bot_id().clone(),
            Some(thread.id().clone()),
            payload,
            thread.created_at(),
        ))
    }

    /// Load a Thread from the derived view.
    pub fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<Thread>, StorageError> {
        self.check_fault("get_thread")?;
        let guard = self.lock()?;
        load_thread(&guard, thread_id)
    }

    /// List Threads owned by `bot_id` in creation order.
    pub fn list_threads(&self, bot_id: &BotId) -> Result<Vec<Thread>, StorageError> {
        let guard = self.lock()?;
        list_threads_conn(&guard, bot_id)
    }

    /// List every Thread in creation order.
    pub fn list_all_threads(&self) -> Result<Vec<Thread>, StorageError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT id, bot_id, title, parent_thread_id, priority, status, created_at
             FROM threads ORDER BY created_seq ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })?;
        let raw = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        raw.into_iter().map(decode_thread_row).collect()
    }

    // ---------------------------------------------------------------------
    // Inbox
    // ---------------------------------------------------------------------

    /// Admit a durable inbox item, reconciling by id/type and dedup key.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn enqueue_inbox(
        &self,
        thread_id: &ThreadId,
        item: InboxItem,
    ) -> Result<InboxEnqueueOutcome, StorageError> {
        self.check_fault("enqueue_inbox")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, thread_id)?;
        let mut item = item;
        item.dedup_key = effective_dedup_key_string(&item.dedup_key, item.id.as_str());
        let normalized = InboxItemPayload::from_domain(&item)?.into_domain()?;
        let mut item = normalized;
        item.dedup_key = effective_dedup_key_string(&item.dedup_key, item.id.as_str());

        if let Some((existing_thread, existing_type, item_json)) =
            query_inbox_row_by_id(&tx, &item.id)?
        {
            if existing_thread != thread_id.as_str() || existing_type != item.item_type.as_str() {
                return Err(StorageError::Conflict(format!(
                    "inbox item {} already exists with different thread/type",
                    item.id
                )));
            }
            let existing_payload: InboxItemPayload = serde_json::from_str(&item_json)?;
            let existing_item = existing_payload.into_domain()?;
            ensure_same_inbox_content(&item, &existing_item)?;
            let message = message_from_item(thread_id, &existing_item);
            return Ok(InboxEnqueueOutcome {
                message,
                item: existing_item,
                deduplicated: true,
                event: None,
            });
        }
        if let Some(existing_message) = load_message_by_id(&tx, item.id.as_str())? {
            let expected_type = message_item_type(item.item_type);
            if existing_message.thread_id() != thread_id
                || existing_message.item_type() != Some(expected_type)
            {
                return Err(StorageError::Conflict(format!(
                    "message {} already exists with different thread/type",
                    item.id
                )));
            }
            ensure_same_message_content(&item, &existing_message)?;
            let existing_item = inbox_item_from_message(&item, &existing_message);
            return Ok(InboxEnqueueOutcome {
                message: existing_message,
                item: existing_item,
                deduplicated: true,
                event: None,
            });
        }
        if let Some((existing_id, existing_thread, item_json)) =
            query_inbox_row_by_dedup(&tx, thread_id, &item.dedup_key)?
        {
            if existing_thread != thread_id.as_str() {
                return Err(StorageError::Conflict(
                    "dedup key belongs to another thread".to_owned(),
                ));
            }
            let existing_payload: InboxItemPayload = serde_json::from_str(&item_json)?;
            let existing_item = existing_payload.into_domain()?;
            let message = message_from_item(thread_id, &existing_item);
            let _ = existing_id;
            return Ok(InboxEnqueueOutcome {
                message,
                item: existing_item,
                deduplicated: true,
                event: None,
            });
        }
        if let Some(existing_message) = query_message_by_dedup(&tx, thread_id, &item.dedup_key)? {
            let existing_item = inbox_item_from_message(&item, &existing_message);
            return Ok(InboxEnqueueOutcome {
                message: existing_message,
                item: existing_item,
                deduplicated: true,
                event: None,
            });
        }

        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::InboxEnqueued,
                bot_id,
                Some(thread_id.clone()),
                payload_value(&InboxEnqueuedPayload {
                    item: InboxItemPayload::from_domain(&item)?,
                })?,
                item.created_at,
            ),
        )?;
        let message = message_from_item(thread_id, &item);
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(InboxEnqueueOutcome {
            message,
            item,
            deduplicated: false,
            event: Some(event),
        })
    }

    /// Deliver a batch of pending inbox items in one transaction.
    pub fn deliver_inbox_batch(
        &self,
        thread_id: &ThreadId,
        inbox_ids: &[MessageId],
        created_at: Timestamp,
    ) -> Result<InboxDeliveryOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, thread_id)?;
        let mut events = Vec::with_capacity(inbox_ids.len());
        let mut messages = Vec::with_capacity(inbox_ids.len());
        for inbox_id in inbox_ids {
            let item = load_pending_inbox_item(&tx, thread_id, inbox_id)?;
            let message = message_from_item(thread_id, &item);
            let item_type = match item.item_type {
                InboxItemType::User => ItemTypePayload::User,
                InboxItemType::Synthetic => ItemTypePayload::Synthetic,
            };
            let event = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::InboxDelivered,
                    bot_id.clone(),
                    Some(thread_id.clone()),
                    payload_value(&InboxDeliveredPayload {
                        inbox_id: inbox_id.to_string(),
                        item_type,
                        message: MessagePayload::from_domain(&message)?,
                    })?,
                    created_at,
                ),
            )?;
            events.push(event);
            messages.push(message);
        }
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(InboxDeliveryOutcome { messages, events })
    }

    /// Deliver one pending inbox item.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn deliver_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        created_at: Timestamp,
    ) -> Result<InboxDeliveryOutcome, StorageError> {
        self.deliver_inbox_batch(thread_id, std::slice::from_ref(inbox_id), created_at)
    }

    /// Cancel a pending inbox item.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn cancel_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        reason: InboxCancelReason,
        created_at: Timestamp,
    ) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, thread_id)?;
        let _ = load_pending_inbox_item(&tx, thread_id, inbox_id).map_err(|_| {
            StorageError::Conflict(format!(
                "inbox item {inbox_id} is not pending in thread {thread_id}"
            ))
        })?;
        let reason_payload = match reason {
            InboxCancelReason::User => InboxCancelReasonPayload::User,
            InboxCancelReason::WaitConsumed => InboxCancelReasonPayload::WaitConsumed,
        };
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::InboxCancelled,
                bot_id,
                Some(thread_id.clone()),
                payload_value(&InboxCancelledPayload {
                    inbox_id: inbox_id.to_string(),
                    reason: reason_payload,
                })?,
                created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Change the delivery mode of a pending inbox item.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn change_inbox_delivery(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
        delivery: DeliveryMode,
        created_at: Timestamp,
    ) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, thread_id)?;
        let item = load_pending_inbox_item(&tx, thread_id, inbox_id).map_err(|_| {
            StorageError::Conflict(format!(
                "inbox item {inbox_id} is not pending in thread {thread_id}"
            ))
        })?;
        if item.delivery == delivery {
            return Err(StorageError::Conflict(format!(
                "inbox item {inbox_id} already has delivery {}",
                delivery.as_str()
            )));
        }
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::InboxDeliveryChanged,
                bot_id,
                Some(thread_id.clone()),
                payload_value(&InboxDeliveryChangedPayload {
                    inbox_id: inbox_id.to_string(),
                    delivery: match delivery {
                        DeliveryMode::Steer => DeliveryPayload::Steer,
                        DeliveryMode::Queue => DeliveryPayload::Queue,
                    },
                })?,
                created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Read pending inbox entries for `thread_id` in enqueue order.
    pub fn inbox_pending(&self, thread_id: &ThreadId) -> Result<Vec<InboxEntry>, StorageError> {
        let guard = self.lock()?;
        query_inbox_pending(&guard, thread_id)
    }

    /// Read pending inbox entries including tombstone Threads (read-only).
    pub fn inbox(&self, thread_id: &ThreadId) -> Result<Vec<InboxEntry>, StorageError> {
        self.inbox_pending(thread_id)
    }

    /// Read pending waking inbox entries that are not suspended by a user interrupt.
    pub fn pending_waking_inbox(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<InboxEntry>, StorageError> {
        let guard = self.lock()?;
        pending_waking_inbox_conn(&guard, thread_id)
    }

    /// Whether the latest execution.interrupted marker is still suspending pending wakes.
    pub fn interrupt_mark_suspended(&self, thread_id: &ThreadId) -> Result<bool, StorageError> {
        let guard = self.lock()?;
        let last_interrupt = latest_interruption_seq(&guard, thread_id)?;
        let last_wake = latest_wake_signal_seq(&guard, thread_id)?;
        Ok(matches!(
            (last_interrupt, last_wake),
            (Some(i), w) if w.is_none_or(|w| w <= i)
        ))
    }

    /// Latest wake signal sequence (inbox.enqueued wake=true or delivery.changed steer).
    pub fn latest_wake_signal_seq(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<u64>, StorageError> {
        let guard = self.lock()?;
        latest_wake_signal_seq(&guard, thread_id)
    }

    /// Latest execution.interrupted sequence.
    pub fn latest_interrupt_seq(&self, thread_id: &ThreadId) -> Result<Option<u64>, StorageError> {
        let guard = self.lock()?;
        latest_interruption_seq(&guard, thread_id)
    }

    /// Return pending inbox ids in enqueue order.
    pub fn inbox_pending_ids(&self, thread_id: &ThreadId) -> Result<Vec<MessageId>, StorageError> {
        Ok(self
            .inbox_pending(thread_id)?
            .into_iter()
            .map(|entry| entry.item.id)
            .collect())
    }

    // ---------------------------------------------------------------------
    // Model, history, checkpoints
    // ---------------------------------------------------------------------

    /// Append `message.appended` to a Thread's canonical history.
    pub fn append_message(&self, message: &Message) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, message.thread_id())?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::MessageAppended,
                bot_id,
                Some(message.thread_id().clone()),
                payload_value(&MessagePayload::from_domain(message)?)?,
                message.created_at(),
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Append `model.requested` for a Thread wake turn.
    pub fn record_model_request(
        &self,
        record: ModelRequestRecord,
    ) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, &record.thread_id)?;
        let payload = payload_value(&ModelRequestPayload {
            turn_id: record.turn_id.to_string(),
            trigger_message_id: record.trigger_message_id.to_string(),
            reply_message_id: record.reply_message_id.to_string(),
            message_ids: record.message_ids.iter().map(ToString::to_string).collect(),
        })?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ModelRequested,
                bot_id,
                Some(record.thread_id),
                payload,
                record.created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Append a terminal `model.failed` event.
    pub fn record_model_failed(
        &self,
        record: ModelFailedRecord,
    ) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, &record.thread_id)?;
        let payload = payload_value(&ModelFailedPayload {
            turn_id: record.turn_id.to_string(),
            trigger_message_id: record.trigger_message_id.to_string(),
            reply_message_id: record.reply_message_id.to_string(),
            error: ErrorPayload::from_domain(&record.error),
        })?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ModelFailed,
                bot_id,
                Some(record.thread_id),
                payload,
                record.created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Atomically commit `model.responded`, reply `message.appended`, tool
    /// intents or Step checkpoint.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn commit_model_response(
        &self,
        commit: ModelResponseCommit,
    ) -> Result<ModelResponseOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, &commit.thread_id)?;
        if commit.reply.thread_id() != &commit.thread_id {
            return Err(StorageError::InvalidEvent(format!(
                "reply message belongs to thread {}, expected {}",
                commit.reply.thread_id(),
                commit.thread_id
            )));
        }
        if commit.reply.item_type().is_some() {
            return Err(StorageError::InvalidEvent(
                "model reply message must have item_type null".to_owned(),
            ));
        }
        if commit.reply.source() != &MessageSource::Model {
            return Err(StorageError::InvalidEvent(
                "model reply message source must be model".to_owned(),
            ));
        }
        let response_payload = payload_value(&ModelResponsePayload {
            turn_id: commit.turn_id.to_string(),
            reply_message_id: commit.reply.id().to_string(),
            content: commit
                .reply
                .content()
                .iter()
                .map(ContentBlockPayload::from_domain)
                .collect::<Result<Vec<_>, _>>()?,
            finish_reason: commit.finish_reason,
            usage: commit.usage.clone().map(value_to_json),
        })?;
        let model_responded = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ModelResponded,
                bot_id.clone(),
                Some(commit.thread_id.clone()),
                response_payload,
                commit.created_at,
            ),
        )?;
        let reply_appended = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::MessageAppended,
                bot_id.clone(),
                Some(commit.thread_id.clone()),
                payload_value(&MessagePayload::from_domain(&commit.reply)?)?,
                commit.created_at,
            ),
        )?;
        let mut tool_started = Vec::new();
        let mut checkpoint = None;
        if commit.tool_calls.is_empty() {
            checkpoint = Some(append_step_checkpoint_tx(
                &tx,
                &bot_id,
                &commit.thread_id,
                StepCheckpointInput {
                    turn_id: commit.turn_id.clone(),
                    reply_message_id: commit.reply.id().clone(),
                    consumed_message_ids: commit.consumed_message_ids.clone(),
                },
                commit.created_at,
            )?);
        } else {
            for spec in &commit.tool_calls {
                let event = append_event_tx(
                    &tx,
                    NewEvent::new(
                        EventKind::ToolCallStarted,
                        bot_id.clone(),
                        Some(commit.thread_id.clone()),
                        payload_value(&ToolCallStartedPayload {
                            call_id: spec.call_id.to_string(),
                            turn_id: commit.turn_id.to_string(),
                            reply_message_id: commit.reply.id().to_string(),
                            provider_call_id: spec.provider_call_id.clone(),
                            tool_name: spec.tool_name.clone(),
                            input: value_to_json(spec.input.clone()),
                            idempotency_key: spec.idempotency_key.clone(),
                            attempt: spec.attempt,
                        })?,
                        commit.created_at,
                    ),
                )?;
                tool_started.push(event);
            }
        }
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(ModelResponseOutcome {
            model_responded,
            reply_appended,
            tool_started,
            checkpoint,
        })
    }

    /// Load canonical Thread history messages in append order.
    pub fn thread_history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, StorageError> {
        let guard = self.lock()?;
        thread_history_conn(&guard, thread_id)
    }

    /// Load canonical Thread history with deterministic error-context injection.
    pub fn thread_message_projections(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<MessageProjection>, StorageError> {
        let guard = self.lock()?;
        let messages = thread_history_conn(&guard, thread_id)?;
        let latest_error = latest_terminal_error_info(&guard, thread_id)?;
        let target = match &latest_error {
            Some((error_seq, _)) => next_user_message_after(&guard, thread_id, *error_seq)?,
            None => None,
        };
        Ok(messages
            .into_iter()
            .map(|message| MessageProjection {
                error_context: if target.as_ref() == Some(message.id()) {
                    latest_error.as_ref().map(|(_, error)| error.clone())
                } else {
                    None
                },
                message,
            })
            .collect())
    }

    /// Error context annotation for one message projection, when applicable.
    pub fn error_context_for_message(
        &self,
        thread_id: &ThreadId,
        message_id: &MessageId,
    ) -> Result<Option<ErrorInfo>, StorageError> {
        let guard = self.lock()?;
        let Some((error_seq, error)) = latest_terminal_error_info(&guard, thread_id)? else {
            return Ok(None);
        };
        let target = next_user_message_after(&guard, thread_id, error_seq)?;
        Ok(if target.as_ref() == Some(message_id) {
            Some(error)
        } else {
            None
        })
    }

    /// Load one Message payload by identifier.
    pub fn get_message(&self, message_id: &MessageId) -> Result<Option<Message>, StorageError> {
        let guard = self.lock()?;
        load_message_by_id(&guard, message_id.as_str())
    }

    /// Read ordered model request/response trace entries for `thread_id`.
    pub fn model_trace(&self, thread_id: &ThreadId) -> Result<Vec<ModelTraceEntry>, StorageError> {
        let guard = self.lock()?;
        query_model_trace(&guard, thread_id)
    }

    /// Read all Step checkpoints for `thread_id` in commit order.
    pub fn checkpoints(&self, thread_id: &ThreadId) -> Result<Vec<StepCheckpoint>, StorageError> {
        let guard = self.lock()?;
        query_checkpoints(&guard, thread_id, false)
    }

    /// Read the latest committed Step checkpoint for `thread_id`.
    pub fn latest_checkpoint(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<StepCheckpoint>, StorageError> {
        let guard = self.lock()?;
        Ok(query_checkpoints(&guard, thread_id, true)?
            .into_iter()
            .next())
    }

    /// Append `turn.resumed` for an automatic restart attempt.
    pub fn record_turn_resumed(
        &self,
        thread_id: &ThreadId,
        trigger_message_id: &MessageId,
        attempt: u32,
        created_at: Timestamp,
    ) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, thread_id)?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::TurnResumed,
                bot_id,
                Some(thread_id.clone()),
                payload_value(&TurnResumedPayload {
                    trigger_message_id: trigger_message_id.to_string(),
                    attempt,
                })?,
                created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Count `turn.resumed` attempts recorded for a trigger cycle.
    pub fn turn_resume_count(
        &self,
        thread_id: &ThreadId,
        trigger_message_id: &MessageId,
    ) -> Result<u32, StorageError> {
        let guard = self.lock()?;
        let count: i64 = guard.query_row(
            "SELECT COUNT(*) FROM turn_resumes WHERE thread_id = ?1 AND trigger_message_id = ?2",
            params![thread_id.as_str(), trigger_message_id.as_str()],
            |row| row.get(0),
        )?;
        u32::try_from(count)
            .map_err(|_| StorageError::InvalidEvent("resume count overflow".to_owned()))
    }

    // ---------------------------------------------------------------------
    // Tool call ledger
    // ---------------------------------------------------------------------

    /// Append a standalone `tool.call.started` intent.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn start_tool_call(
        &self,
        request: StartToolCallRequest,
    ) -> Result<StoredEvent, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, &request.thread_id)?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ToolCallStarted,
                bot_id,
                Some(request.thread_id.clone()),
                payload_value(&ToolCallStartedPayload {
                    call_id: request.spec.call_id.to_string(),
                    turn_id: request.turn_id.to_string(),
                    reply_message_id: request.reply_message_id.to_string(),
                    provider_call_id: request.spec.provider_call_id.clone(),
                    tool_name: request.spec.tool_name.clone(),
                    input: value_to_json(request.spec.input.clone()),
                    idempotency_key: request.spec.idempotency_key.clone(),
                    attempt: request.spec.attempt,
                })?,
                request.created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Commit `tool.call.completed`, its result message, and optional checkpoint.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn complete_tool_call(
        &self,
        request: CompleteToolCall,
    ) -> Result<ToolCallOutcome, StorageError> {
        self.check_fault("complete_tool_call")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let (bot_id, thread_id) = load_tool_call_thread(&tx, &request.call_id)?;
        ensure_thread_active_for_write(&tx, &thread_id)?;
        let outcome = append_tool_completed_tx(
            &tx,
            &bot_id,
            &thread_id,
            &request.call_id,
            request.status,
            request.result.clone(),
            request.error.clone(),
            request.duration_ms,
            &request.result_message,
            request.created_at,
        )?;
        let checkpoint = request
            .checkpoint
            .map(|checkpoint| {
                append_step_checkpoint_tx(&tx, &bot_id, &thread_id, checkpoint, request.created_at)
            })
            .transpose()?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(ToolCallOutcome {
            terminal_event: outcome.0,
            result_message_event: outcome.1,
            checkpoint,
        })
    }

    /// Commit `tool.call.failed`, its error result message, and optional checkpoint.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn fail_tool_call(&self, request: FailToolCall) -> Result<ToolCallOutcome, StorageError> {
        self.check_fault("fail_tool_call")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let (bot_id, thread_id) = load_tool_call_thread(&tx, &request.call_id)?;
        ensure_thread_active_for_write(&tx, &thread_id)?;
        let outcome = append_tool_failed_tx(
            &tx,
            &bot_id,
            &thread_id,
            &request.call_id,
            &request.error,
            &request.result_message,
            request.created_at,
        )?;
        let checkpoint = request
            .checkpoint
            .map(|checkpoint| {
                append_step_checkpoint_tx(&tx, &bot_id, &thread_id, checkpoint, request.created_at)
            })
            .transpose()?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(ToolCallOutcome {
            terminal_event: outcome.0,
            result_message_event: outcome.1,
            checkpoint,
        })
    }

    /// Query one tool call ledger row by `call_id`.
    pub fn get_tool_call(
        &self,
        call_id: &ToolCallId,
    ) -> Result<Option<ToolCallRecord>, StorageError> {
        let guard = self.lock()?;
        query_tool_call(&guard, call_id)
    }

    /// Query one tool call ledger row by Bot-scoped idempotency key.
    pub fn find_tool_call_by_idempotency(
        &self,
        bot_id: &BotId,
        idempotency_key: &str,
    ) -> Result<Option<ToolCallRecord>, StorageError> {
        let guard = self.lock()?;
        let row: Option<i64> = guard
            .query_row(
                "SELECT rowid FROM tool_calls WHERE bot_id = ?1 AND idempotency_key = ?2",
                params![bot_id.as_str(), idempotency_key],
                |row| row.get(0),
            )
            .optional()?;
        let Some(rowid) = row else {
            return Ok(None);
        };
        query_tool_call_by_rowid(&guard, rowid)
    }

    /// Evaluate idempotency reuse/conflict for `(bot_id, idempotency_key)`.
    pub fn check_idempotency(
        &self,
        bot_id: &BotId,
        idempotency_key: &str,
        tool_name: &str,
        input: &Value,
    ) -> Result<IdempotencyCheck, StorageError> {
        let Some(record) = self.find_tool_call_by_idempotency(bot_id, idempotency_key)? else {
            return Ok(IdempotencyCheck::Fresh);
        };
        if record.status == ToolCallStatus::Started {
            return Ok(IdempotencyCheck::Conflict(format!(
                "tool call {} with idempotency key {idempotency_key} is still started",
                record.call_id
            )));
        }
        let stored_input: Value = serde_json::from_str(&record.input_json)?;
        if record.tool_name == tool_name && stored_input == *input {
            Ok(IdempotencyCheck::Cached(record))
        } else {
            Ok(IdempotencyCheck::Conflict(format!(
                "idempotency key {idempotency_key} already used with different canonical parameters"
            )))
        }
    }

    /// List tool call records for a Thread in start order.
    pub fn tool_calls_for_thread(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<ToolCallRecord>, StorageError> {
        let guard = self.lock()?;
        query_tool_calls(
            &guard,
            "WHERE thread_id = ?1 ORDER BY rowid ASC",
            params![thread_id.as_str()],
        )
    }

    /// List tool call records for a turn in start order.
    pub fn tool_calls_for_turn(
        &self,
        thread_id: &ThreadId,
        turn_id: &TurnId,
    ) -> Result<Vec<ToolCallRecord>, StorageError> {
        let guard = self.lock()?;
        query_tool_calls(
            &guard,
            "WHERE thread_id = ?1 AND turn_id = ?2 ORDER BY rowid ASC",
            params![thread_id.as_str(), turn_id.as_str()],
        )
    }

    /// List unterminal started tool calls for a Thread in start seq/call_id order.
    pub fn unterminal_tool_calls(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<ToolCallRecord>, StorageError> {
        let guard = self.lock()?;
        query_tool_calls(
            &guard,
            "WHERE thread_id = ?1 AND status = 'started' ORDER BY rowid ASC, call_id ASC",
            params![thread_id.as_str()],
        )
    }

    // ---------------------------------------------------------------------
    // Background Job ledger and wait operations
    // ---------------------------------------------------------------------

    /// Append a `job.started` event before executing backgroundable work.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn start_job(&self, record: JobStartRecord) -> Result<StoredEvent, StorageError> {
        self.check_fault("start_job")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, &record.thread_id)?;
        let payload = payload_value(&JobStartedPayload {
            job_id: record.job_id.to_string(),
            call_id: record.call_id.to_string(),
            turn_id: record.turn_id.to_string(),
            reply_message_id: record.reply_message_id.to_string(),
            tool_name: record.tool_name.clone(),
            job_type: match record.job_type {
                JobType::Shell => JobTypePayload::Shell,
                JobType::Subagent => JobTypePayload::Subagent,
            },
            description: record.description.clone(),
            input: value_to_json(record.input.clone()),
            background: record.background,
            notification_id: record.notification_id.as_ref().map(ToString::to_string),
            child_thread_id: record.child_thread_id.as_ref().map(ToString::to_string),
        })?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::JobStarted,
                bot_id,
                Some(record.thread_id),
                payload,
                record.created_at,
            ),
        )?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(event)
    }

    /// Atomically start a background Job and commit its running origin tool result.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn start_background_job_with_completion(
        &self,
        request: BackgroundJobStartWithCompletionRequest,
    ) -> Result<BackgroundJobStartWithCompletionOutcome, StorageError> {
        self.check_fault("start_background_job_with_completion")?;
        let record = request.job;
        let completion = request.completion;
        if !record.background || record.notification_id.is_none() {
            return Err(StorageError::InvalidArgument(
                "background job start requires background=true and notification_id".to_owned(),
            ));
        }
        if completion.call_id != record.call_id {
            return Err(StorageError::InvalidArgument(
                "background job start completion call_id must equal origin call_id".to_owned(),
            ));
        }
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let bot_id = ensure_thread_active_for_write(&tx, &record.thread_id)?;
        let payload = payload_value(&JobStartedPayload {
            job_id: record.job_id.to_string(),
            call_id: record.call_id.to_string(),
            turn_id: record.turn_id.to_string(),
            reply_message_id: record.reply_message_id.to_string(),
            tool_name: record.tool_name.clone(),
            job_type: match record.job_type {
                JobType::Shell => JobTypePayload::Shell,
                JobType::Subagent => JobTypePayload::Subagent,
            },
            description: record.description.clone(),
            input: value_to_json(record.input.clone()),
            background: record.background,
            notification_id: record.notification_id.as_ref().map(ToString::to_string),
            child_thread_id: record.child_thread_id.as_ref().map(ToString::to_string),
        })?;
        let job_started = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::JobStarted,
                bot_id.clone(),
                Some(record.thread_id.clone()),
                payload,
                record.created_at,
            ),
        )?;
        let outcome = append_tool_completed_tx(
            &tx,
            &bot_id,
            &record.thread_id,
            &completion.call_id,
            completion.status,
            completion.result,
            completion.error,
            completion.duration_ms,
            &completion.result_message,
            record.created_at,
        )?;
        let checkpoint = completion
            .checkpoint
            .map(|checkpoint| {
                append_step_checkpoint_tx(
                    &tx,
                    &bot_id,
                    &record.thread_id,
                    checkpoint,
                    record.created_at,
                )
            })
            .transpose()?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(BackgroundJobStartWithCompletionOutcome {
            job_started,
            tool_outcome: ToolCallOutcome {
                terminal_event: outcome.0,
                result_message_event: outcome.1,
                checkpoint,
            },
        })
    }

    /// Atomically convert all running foreground backgroundable Jobs of a
    /// Thread to background observation.
    pub fn background_thread_jobs(
        &self,
        thread_id: &ThreadId,
        created_at: Timestamp,
        ids: &mut dyn IdGenerator,
    ) -> Result<BackgroundThreadOutcome, StorageError> {
        self.background_thread_jobs_with_checkpoint(thread_id, created_at, ids, None)
    }

    /// Atomically convert foreground Jobs and optionally append a Step checkpoint.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn background_thread_jobs_with_checkpoint(
        &self,
        thread_id: &ThreadId,
        created_at: Timestamp,
        ids: &mut dyn IdGenerator,
        checkpoint: Option<StepCheckpointInput>,
    ) -> Result<BackgroundThreadOutcome, StorageError> {
        self.check_fault("background_thread_jobs_with_checkpoint")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let Some(thread) = load_thread(&tx, thread_id)? else {
            return Err(StorageError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            });
        };
        if thread.status() != ThreadStatus::Active {
            return Ok(BackgroundThreadOutcome {
                backgrounded_job_ids: Vec::new(),
                events: Vec::new(),
            });
        }
        let bot_id = thread.bot_id().clone();
        let jobs = query_background_jobs(
            &tx,
            &BackgroundJobQuery {
                thread_id: Some(thread_id.clone()),
                status: Some(JobStatus::Running),
                background: Some(false),
                ..BackgroundJobQuery::default()
            },
        )?;
        if jobs.is_empty() {
            return Ok(BackgroundThreadOutcome {
                backgrounded_job_ids: Vec::new(),
                events: Vec::new(),
            });
        }
        let mut events = Vec::new();
        let mut job_ids = Vec::new();
        for job in jobs {
            let notification_id = ids.next_message_id();
            let (result_json, output_text) = running_result_for_job(&job);
            let duration_ms = created_at
                .as_unix_millis()
                .saturating_sub(job.started_at.as_unix_millis());
            let backgrounded = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::JobBackgrounded,
                    bot_id.clone(),
                    Some(thread_id.clone()),
                    payload_value(&JobBackgroundedPayload {
                        job_id: job.job_id.to_string(),
                        notification_id: notification_id.to_string(),
                    })?,
                    created_at,
                ),
            )?;
            events.push(backgrounded);
            let result_message_id = ids.next_message_id();
            let result_message = tool_result_message(
                result_message_id,
                thread_id,
                &job.tool_name,
                &job.call_id,
                &output_text,
                false,
                created_at,
            );
            let completion = append_tool_completed_tx(
                &tx,
                &bot_id,
                thread_id,
                &job.call_id,
                ToolCompletionStatus::Ok,
                Some(result_json),
                None,
                duration_ms,
                &result_message,
                created_at,
            )?;
            events.push(completion.0);
            events.push(completion.1);
            let reminder_id = ids.next_message_id();
            let reminder_text = format!(
                "The user moved the running tool {} to the background. Work continues as job {}; you will be notified when it finishes.",
                job.tool_name, job.job_id
            );
            let reminder_metadata = json!({
                "kind": "backgrounded",
                "job_id": job.job_id.to_string(),
                "tool_name": job.tool_name,
            })
            .to_string();
            let reminder_item = InboxItem::new(
                reminder_id,
                InboxItemType::Synthetic,
                DeliveryMode::Steer,
                true,
                MessageSource::System,
                vec![ContentBlock::text(&reminder_text, Provenance::System)],
                format!("reminder-{}", job.job_id),
                Some(reminder_metadata),
                created_at,
            );
            let reminder =
                append_inbox_enqueued_tx(&tx, &bot_id, thread_id, &reminder_item, created_at)?;
            events.push(reminder);
            job_ids.push(job.job_id);
        }
        if let Some(checkpoint) = checkpoint {
            let event = append_step_checkpoint_tx(&tx, &bot_id, thread_id, checkpoint, created_at)?;
            events.push(event);
        }
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(BackgroundThreadOutcome {
            backgrounded_job_ids: job_ids,
            events,
        })
    }

    /// Complete a running Job, optionally with active wait results in one transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn complete_job(
        &self,
        request: JobCompletionRequest,
    ) -> Result<JobCompletionOutcome, StorageError> {
        self.complete_job_impl(request, None)
    }

    /// Complete a foreground Job and its origin tool call in one transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn complete_job_with_origin_tool(
        &self,
        request: JobCompletionWithOriginRequest,
    ) -> Result<JobCompletionOutcome, StorageError> {
        let JobCompletionWithOriginRequest {
            job_id,
            status,
            result,
            output,
            error,
            timeout,
            origin,
            checkpoint,
            notification_suppressed_by_wait,
            created_at,
        } = request;
        let completion = JobCompletionRequest {
            job_id,
            status,
            result,
            output,
            error,
            timeout,
            notification_suppressed_by_wait,
            wait_completions: Vec::new(),
            checkpoints: checkpoint.into_iter().collect(),
            created_at,
        };
        self.complete_job_impl(completion, Some(origin))
    }

    fn complete_job_impl(
        &self,
        request: JobCompletionRequest,
        origin: Option<OriginToolCompletion>,
    ) -> Result<JobCompletionOutcome, StorageError> {
        if origin.is_some() {
            self.check_fault("complete_job_with_origin_tool")?;
        } else {
            self.check_fault("complete_job")?;
        }
        if let Some(origin) = &origin
            && origin.call_id != request.job_id
        {
            return Err(StorageError::InvalidArgument(
                "origin call_id must equal job_id".to_owned(),
            ));
        }
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let job = query_background_job_conn(&tx, &request.job_id)?.ok_or_else(|| {
            StorageError::NotFound {
                entity: "job",
                id: request.job_id.to_string(),
            }
        })?;
        ensure_thread_active_for_write(&tx, &job.thread_id)?;
        if job.status != JobStatus::Running {
            return Err(StorageError::Conflict(format!(
                "job {} already has terminal status {}",
                job.job_id,
                job.status.as_str()
            )));
        }
        if request.status == JobStatus::Running {
            return Err(StorageError::InvalidArgument(
                "job completion status cannot be running".to_owned(),
            ));
        }
        let suppressed =
            request.notification_suppressed_by_wait || !request.wait_completions.is_empty();
        let completion_payload = JobCompletedPayload {
            job_id: job.job_id.to_string(),
            status: match request.status {
                JobStatus::Completed => JobCompletedStatusPayload::Completed,
                JobStatus::Error => JobCompletedStatusPayload::Error,
                JobStatus::Cancelled => JobCompletedStatusPayload::Cancelled,
                JobStatus::Running => unreachable!(),
            },
            result: request.result.clone().map(value_to_json),
            output: request.output.clone(),
            error: request.error.as_ref().map(ErrorPayload::from_domain),
            timeout: request.timeout,
            notification_suppressed_by_wait: if suppressed { Some(true) } else { None },
        };
        let job_completed = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::JobCompleted,
                job.bot_id.clone(),
                Some(job.thread_id.clone()),
                payload_value(&completion_payload)?,
                request.created_at,
            ),
        )?;
        let mut notification_event = None;
        if !suppressed
            && job.notification_id.is_some()
            && job.notification_state == NotificationState::Pending
        {
            let notification_id = job.notification_id.clone().expect("checked some");
            let item = build_job_notification_item(
                &job,
                request.status,
                request.output.as_deref(),
                request.error.as_ref(),
                request.timeout,
                request.result.as_ref(),
                notification_id,
                true,
                request.created_at,
                false,
            )?;
            let event = append_inbox_enqueued_tx(
                &tx,
                &job.bot_id,
                &job.thread_id,
                &item,
                request.created_at,
            )?;
            notification_event = Some(event);
        }
        let mut wait_tool_events = Vec::new();
        for completion in &request.wait_completions {
            let outcome = append_tool_completed_tx(
                &tx,
                &job.bot_id,
                &job.thread_id,
                &completion.call_id,
                completion.status,
                completion.result.clone(),
                completion.error.clone(),
                completion.duration_ms,
                &completion.result_message,
                request.created_at,
            )?;
            wait_tool_events.push(ToolCallOutcome {
                terminal_event: outcome.0,
                result_message_event: outcome.1,
                checkpoint: None,
            });
        }
        if let Some(origin) = origin {
            let outcome = append_tool_completed_tx(
                &tx,
                &job.bot_id,
                &job.thread_id,
                &origin.call_id,
                origin.status,
                origin.result,
                origin.error,
                origin.duration_ms,
                &origin.result_message,
                request.created_at,
            )?;
            wait_tool_events.push(ToolCallOutcome {
                terminal_event: outcome.0,
                result_message_event: outcome.1,
                checkpoint: None,
            });
        }
        let mut checkpoints = Vec::new();
        for checkpoint in &request.checkpoints {
            checkpoints.push(append_step_checkpoint_tx(
                &tx,
                &job.bot_id,
                &job.thread_id,
                checkpoint.clone(),
                request.created_at,
            )?);
        }
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(JobCompletionOutcome {
            job_completed,
            notification_event,
            wait_tool_events,
            checkpoints,
        })
    }

    /// Consume a terminal Job result for one or more wait calls atomically.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn consume_wait_result(
        &self,
        request: ConsumeWaitResultRequest,
    ) -> Result<WaitConsumeOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let job = query_background_job_conn(&tx, &request.job_id)?.ok_or_else(|| {
            StorageError::NotFound {
                entity: "job",
                id: request.job_id.to_string(),
            }
        })?;
        if job.thread_id != request.thread_id {
            return Err(StorageError::Conflict(format!(
                "job {} belongs to another thread",
                job.job_id
            )));
        }
        ensure_thread_active_for_write(&tx, &request.thread_id)?;
        if job.status == JobStatus::Running {
            return Err(StorageError::Conflict(format!(
                "job {} is still running",
                job.job_id
            )));
        }
        if request.wait_completions.is_empty() {
            return Err(StorageError::InvalidArgument(
                "consume_wait_result requires at least one wait completion".to_owned(),
            ));
        }
        let mut wait_consumed_event = None;
        let mut notification_cancelled_event = None;
        let existing_consumed: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM job_wait_consumed WHERE job_id = ?1",
                params![job.job_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if existing_consumed.is_none()
            && matches!(
                job.notification_state,
                NotificationState::Pending | NotificationState::Admitted
            )
        {
            let mut call_ids: Vec<String> = request
                .wait_completions
                .iter()
                .map(|completion| completion.call_id.to_string())
                .collect();
            call_ids.sort();
            let event = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::JobWaitConsumed,
                    job.bot_id.clone(),
                    Some(job.thread_id.clone()),
                    payload_value(&JobWaitConsumedPayload {
                        job_id: job.job_id.to_string(),
                        wait_call_ids: call_ids,
                        notification_id: job.notification_id.as_ref().map(ToString::to_string),
                    })?,
                    request.created_at,
                ),
            )?;
            wait_consumed_event = Some(event);
            if job.notification_state == NotificationState::Admitted
                && let Some(notification_id) = job.notification_id
            {
                let cancel = append_event_tx(
                    &tx,
                    NewEvent::new(
                        EventKind::InboxCancelled,
                        job.bot_id.clone(),
                        Some(job.thread_id.clone()),
                        payload_value(&InboxCancelledPayload {
                            inbox_id: notification_id.to_string(),
                            reason: InboxCancelReasonPayload::WaitConsumed,
                        })?,
                        request.created_at,
                    ),
                )?;
                notification_cancelled_event = Some(cancel);
            }
        }
        let mut wait_tool_events = Vec::new();
        for completion in &request.wait_completions {
            let outcome = append_tool_completed_tx(
                &tx,
                &job.bot_id,
                &job.thread_id,
                &completion.call_id,
                completion.status,
                completion.result.clone(),
                completion.error.clone(),
                completion.duration_ms,
                &completion.result_message,
                request.created_at,
            )?;
            wait_tool_events.push(ToolCallOutcome {
                terminal_event: outcome.0,
                result_message_event: outcome.1,
                checkpoint: None,
            });
        }
        let mut checkpoints = Vec::new();
        for checkpoint in &request.checkpoints {
            checkpoints.push(append_step_checkpoint_tx(
                &tx,
                &job.bot_id,
                &job.thread_id,
                checkpoint.clone(),
                request.created_at,
            )?);
        }
        let updated = query_background_job_conn(&tx, &job.job_id)?.ok_or_else(|| {
            StorageError::InvalidEvent("job disappeared during transaction".to_owned())
        })?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(WaitConsumeOutcome {
            job: updated,
            wait_consumed_event,
            notification_cancelled_event,
            wait_tool_events,
            checkpoints,
        })
    }

    /// Resolve a wait timeout, checking Job terminal state first in the same transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn resolve_wait_timeout(
        &self,
        request: ResolveWaitTimeoutRequest,
    ) -> Result<WaitTimeoutOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let job = query_background_job_conn(&tx, &request.job_id)?.ok_or_else(|| {
            StorageError::NotFound {
                entity: "job",
                id: request.job_id.to_string(),
            }
        })?;
        if job.thread_id != request.thread_id {
            return Err(StorageError::Conflict(format!(
                "job {} belongs to another thread",
                job.job_id
            )));
        }
        if job.status != JobStatus::Running {
            return Ok(WaitTimeoutOutcome::Terminal(job));
        }
        ensure_thread_active_for_write(&tx, &request.thread_id)?;
        let outcome = append_tool_completed_tx(
            &tx,
            &job.bot_id,
            &job.thread_id,
            &request.wait_completion.call_id,
            request.wait_completion.status,
            request.wait_completion.result.clone(),
            request.wait_completion.error.clone(),
            request.wait_completion.duration_ms,
            &request.wait_completion.result_message,
            request.created_at,
        )?;
        let checkpoint = request
            .checkpoint
            .map(|checkpoint| {
                append_step_checkpoint_tx(
                    &tx,
                    &job.bot_id,
                    &job.thread_id,
                    checkpoint,
                    request.created_at,
                )
            })
            .transpose()?;
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(WaitTimeoutOutcome::TimedOut {
            job,
            completion: ToolCallOutcome {
                terminal_event: outcome.0,
                result_message_event: outcome.1,
                checkpoint: None,
            },
            checkpoint,
        })
    }

    /// Validate a wait target's ownership and backgroundable/child rules.
    pub fn wait_target(
        &self,
        thread_id: &ThreadId,
        job_id: &ToolCallId,
    ) -> Result<BackgroundJobRecord, WaitTargetError> {
        let guard = match self.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(WaitTargetError::Unavailable),
        };
        let Ok(Some(job)) = query_background_job_conn(&guard, job_id) else {
            return Err(WaitTargetError::Unavailable);
        };
        if job.thread_id != *thread_id || !job.background {
            return Err(WaitTargetError::Unavailable);
        }
        if let Some(child_id) = &job.child_thread_id {
            let Ok(Some(child)) = load_thread(&guard, child_id) else {
                return Err(WaitTargetError::Unavailable);
            };
            if child.status() != ThreadStatus::Active || child.parent_thread_id() != Some(thread_id)
            {
                return Err(WaitTargetError::Unavailable);
            }
        }
        Ok(job)
    }

    /// Query background Job ledger rows with optional filters.
    pub fn background_jobs(
        &self,
        query: &BackgroundJobQuery,
    ) -> Result<Vec<BackgroundJobRecord>, StorageError> {
        let guard = self.lock()?;
        query_background_jobs(&guard, query)
    }

    /// Fetch one background Job ledger row.
    pub fn get_background_job(
        &self,
        job_id: &ToolCallId,
    ) -> Result<Option<BackgroundJobRecord>, StorageError> {
        let guard = self.lock()?;
        query_background_job_conn(&guard, job_id)
    }

    /// Fetch one background Job ledger row by notification id.
    pub fn background_job_by_notification_id(
        &self,
        notification_id: &MessageId,
    ) -> Result<Option<BackgroundJobRecord>, StorageError> {
        let guard = self.lock()?;
        let job_id: Option<String> = guard
            .query_row(
                "SELECT job_id FROM background_jobs WHERE notification_id = ?1",
                params![notification_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        let Some(job_id) = job_id else {
            return Ok(None);
        };
        query_background_job_conn(&guard, &payload::parse_tool_call_id(&job_id)?)
    }

    /// List running background (background=1) Jobs for a Thread.
    pub fn active_background_jobs(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<BackgroundJobRecord>, StorageError> {
        self.background_jobs(&BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            status: Some(JobStatus::Running),
            background: Some(true),
            ..BackgroundJobQuery::default()
        })
    }

    /// List running Jobs (foreground and background) for a Thread.
    pub fn running_jobs(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<BackgroundJobRecord>, StorageError> {
        self.background_jobs(&BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            status: Some(JobStatus::Running),
            ..BackgroundJobQuery::default()
        })
    }

    // ---------------------------------------------------------------------
    // Lifecycle: terminate / delete / bot.delete / interrupt
    // ---------------------------------------------------------------------

    /// Terminate a Thread and all active descendants in one transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn terminate_thread(
        &self,
        root_thread_id: &ThreadId,
        reason: Option<String>,
        created_at: Timestamp,
        ids: &mut dyn IdGenerator,
    ) -> Result<LifecycleOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let Some(root) = load_thread(&tx, root_thread_id)? else {
            return Err(StorageError::NotFound {
                entity: "thread",
                id: root_thread_id.to_string(),
            });
        };
        if root.status() != ThreadStatus::Active {
            return Ok(LifecycleOutcome {
                affected_thread_ids: Vec::new(),
                events: Vec::new(),
            });
        }
        let bot_id = root.bot_id().clone();
        let affected =
            collect_subtree_preorder(&tx, root_thread_id, |status| status == ThreadStatus::Active)?;
        let mut events = Vec::new();
        let mut affected_ids = Vec::new();
        for thread in affected {
            let status = thread.status();
            let mut cancelled_turns = Vec::new();
            if status == ThreadStatus::Active {
                let (close_events, open_turns) =
                    close_thread_events_tx(&tx, thread.id(), &bot_id, created_at, ids, false)?;
                events.extend(close_events);
                cancelled_turns = open_turns;
            }
            cancelled_turns.sort();
            cancelled_turns.dedup();
            let payload = ThreadTombstonePayload {
                operation: TombstoneOperationPayload::Terminate,
                caused_by: TombstoneCausePayload {
                    kind: TombstoneCauseKindPayload::ThreadTerminate,
                    root_thread_id: Some(root_thread_id.to_string()),
                    bot_id: None,
                },
                reason: reason.clone(),
                cancelled_open_turns: cancelled_turns.iter().map(ToString::to_string).collect(),
            };
            let event = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::ThreadTerminated,
                    bot_id.clone(),
                    Some(thread.id().clone()),
                    payload_value(&payload)?,
                    created_at,
                ),
            )?;
            events.push(event);
            affected_ids.push(thread.id().clone());
        }
        let affected_set: HashSet<ThreadId> = affected_ids.iter().cloned().collect();
        let cross = close_cross_boundary_child_jobs_tx(&tx, &affected_set, created_at, ids)?;
        events.extend(cross);
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(LifecycleOutcome {
            affected_thread_ids: affected_ids,
            events,
        })
    }

    /// Delete a Thread and all non-deleted descendants in one transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn delete_thread(
        &self,
        root_thread_id: &ThreadId,
        reason: Option<String>,
        created_at: Timestamp,
        ids: &mut dyn IdGenerator,
    ) -> Result<LifecycleOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let Some(root) = load_thread(&tx, root_thread_id)? else {
            return Err(StorageError::NotFound {
                entity: "thread",
                id: root_thread_id.to_string(),
            });
        };
        if root.status() == ThreadStatus::Deleted {
            return Ok(LifecycleOutcome {
                affected_thread_ids: Vec::new(),
                events: Vec::new(),
            });
        }
        let bot_id = root.bot_id().clone();
        let affected = collect_subtree_preorder(&tx, root_thread_id, |status| {
            status != ThreadStatus::Deleted
        })?;
        let mut events = Vec::new();
        let mut affected_ids = Vec::new();
        for thread in affected {
            let status = thread.status();
            let mut cancelled_turns = Vec::new();
            if status == ThreadStatus::Active {
                let (close_events, open_turns) =
                    close_thread_events_tx(&tx, thread.id(), &bot_id, created_at, ids, false)?;
                events.extend(close_events);
                cancelled_turns = open_turns;
            }
            cancelled_turns.sort();
            cancelled_turns.dedup();
            let payload = ThreadTombstonePayload {
                operation: TombstoneOperationPayload::Delete,
                caused_by: TombstoneCausePayload {
                    kind: TombstoneCauseKindPayload::ThreadDelete,
                    root_thread_id: Some(root_thread_id.to_string()),
                    bot_id: None,
                },
                reason: reason.clone(),
                cancelled_open_turns: cancelled_turns.iter().map(ToString::to_string).collect(),
            };
            let event = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::ThreadDeleted,
                    bot_id.clone(),
                    Some(thread.id().clone()),
                    payload_value(&payload)?,
                    created_at,
                ),
            )?;
            events.push(event);
            affected_ids.push(thread.id().clone());
        }
        let affected_set: HashSet<ThreadId> = affected_ids.iter().cloned().collect();
        let cross = close_cross_boundary_child_jobs_tx(&tx, &affected_set, created_at, ids)?;
        events.extend(cross);
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(LifecycleOutcome {
            affected_thread_ids: affected_ids,
            events,
        })
    }

    /// Delete a Bot and cascade tombstones to all non-deleted Threads.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn delete_bot(
        &self,
        bot_id: &BotId,
        reason: Option<String>,
        created_at: Timestamp,
        ids: &mut dyn IdGenerator,
    ) -> Result<BotDeleteOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let Some(bot) = load_bot(&tx, bot_id)? else {
            return Err(StorageError::NotFound {
                entity: "bot",
                id: bot_id.to_string(),
            });
        };
        if bot.status() == BotStatus::Deleted {
            return Ok(BotDeleteOutcome {
                bot_deleted: None,
                affected_thread_ids: Vec::new(),
                events: Vec::new(),
            });
        }
        let bot_deleted = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::BotDeleted,
                bot_id.clone(),
                None,
                payload_value(&BotDeletedPayload {
                    reason: reason.clone(),
                })?,
                created_at,
            ),
        )?;
        let mut events = vec![bot_deleted.clone()];
        let affected =
            collect_forest_preorder(&tx, bot_id, |status| status != ThreadStatus::Deleted)?;
        let mut affected_ids = Vec::new();
        for thread in affected {
            let status = thread.status();
            let mut cancelled_turns = Vec::new();
            if status == ThreadStatus::Active {
                let (close_events, open_turns) =
                    close_thread_events_tx(&tx, thread.id(), bot_id, created_at, ids, false)?;
                events.extend(close_events);
                cancelled_turns = open_turns;
            }
            cancelled_turns.sort();
            cancelled_turns.dedup();
            let payload = ThreadTombstonePayload {
                operation: TombstoneOperationPayload::Delete,
                caused_by: TombstoneCausePayload {
                    kind: TombstoneCauseKindPayload::BotDelete,
                    root_thread_id: None,
                    bot_id: Some(bot_id.to_string()),
                },
                reason: reason.clone(),
                cancelled_open_turns: cancelled_turns.iter().map(ToString::to_string).collect(),
            };
            let event = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::ThreadDeleted,
                    bot_id.clone(),
                    Some(thread.id().clone()),
                    payload_value(&payload)?,
                    created_at,
                ),
            )?;
            events.push(event);
            affected_ids.push(thread.id().clone());
        }
        let affected_set: HashSet<ThreadId> = affected_ids.iter().cloned().collect();
        let cross = close_cross_boundary_child_jobs_tx(&tx, &affected_set, created_at, ids)?;
        events.extend(cross);
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(BotDeleteOutcome {
            bot_deleted: Some(bot_deleted),
            affected_thread_ids: affected_ids,
            events,
        })
    }

    /// Synchronously settle a user interrupt in one transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn interrupt_thread(
        &self,
        thread_id: &ThreadId,
        created_at: Timestamp,
        ids: &mut dyn IdGenerator,
    ) -> Result<InterruptOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let Some(root) = load_thread(&tx, thread_id)? else {
            return Err(StorageError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            });
        };
        if root.status() != ThreadStatus::Active {
            return Ok(InterruptOutcome {
                interrupted: false,
                affected_thread_ids: Vec::new(),
                cancelled_open_turns: Vec::new(),
                events: Vec::new(),
            });
        }
        let bot_id = root.bot_id().clone();
        let subtree =
            collect_subtree_preorder(&tx, thread_id, |status| status == ThreadStatus::Active)?;
        let mut has_work = false;
        for thread in &subtree {
            if thread_has_active_work(&tx, thread.id())? {
                has_work = true;
                break;
            }
        }
        if !has_work {
            return Ok(InterruptOutcome {
                interrupted: false,
                affected_thread_ids: Vec::new(),
                cancelled_open_turns: Vec::new(),
                events: Vec::new(),
            });
        }
        let mut events = Vec::new();
        let mut affected_ids = Vec::new();
        let mut cancelled_open_turns = Vec::new();
        for thread in subtree {
            let (close_events, open_turns) =
                close_thread_events_tx(&tx, thread.id(), &bot_id, created_at, ids, true)?;
            events.extend(close_events);
            cancelled_open_turns.extend(open_turns);
            let marker = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::ExecutionInterrupted,
                    bot_id.clone(),
                    Some(thread.id().clone()),
                    payload_value(&ExecutionInterruptedPayload {
                        reason: "user".to_owned(),
                    })?,
                    created_at,
                ),
            )?;
            events.push(marker);
            affected_ids.push(thread.id().clone());
        }
        let affected_set: HashSet<ThreadId> = affected_ids.iter().cloned().collect();
        let cross = close_cross_boundary_child_jobs_tx(&tx, &affected_set, created_at, ids)?;
        events.extend(cross);
        cancelled_open_turns.sort();
        cancelled_open_turns.dedup();
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(InterruptOutcome {
            interrupted: true,
            affected_thread_ids: affected_ids,
            cancelled_open_turns,
            events,
        })
    }

    // ---------------------------------------------------------------------
    // Fork
    // ---------------------------------------------------------------------

    // TODO(S3): legacy storage fork orchestration retained for old tests; runtime fork semantics live in agos-thread.
    /// Fork a Thread's determined history snapshot into a new active Subthread.
    pub fn fork_thread(
        &self,
        request: ForkThreadRequest,
        ids: &mut dyn IdGenerator,
    ) -> Result<ForkThreadOutcome, StorageError> {
        self.check_fault("fork_thread")?;
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let source =
            load_thread(&tx, &request.source_thread_id)?.ok_or_else(|| StorageError::NotFound {
                entity: "thread",
                id: request.source_thread_id.to_string(),
            })?;
        let (bot_status, _) = load_bot_status(&tx, source.bot_id())?;
        if bot_status != "active" {
            return Err(StorageError::Conflict(format!(
                "bot {} is deleted",
                source.bot_id()
            )));
        }
        let priority = Thread::resolve_child_priority(source.priority(), request.priority)
            .map_err(StorageError::InvalidArgument)?;
        let fork_thread_id = ids.next_thread_id();
        let fork_thread = Thread::from_parts(
            fork_thread_id.clone(),
            source.bot_id().clone(),
            request.title.clone(),
            Some(source.id().clone()),
            priority,
            ThreadStatus::Active,
            request.created_at,
        );
        let bot_id = source.bot_id().clone();
        let mut events = Vec::new();
        let created_payload = ThreadCreatedPayload {
            title: fork_thread.title().map(str::to_owned),
            parent_thread_id: Some(source.id().to_string()),
            priority,
        };
        let created_event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ThreadCreated,
                bot_id.clone(),
                Some(fork_thread_id.clone()),
                payload_value(&created_payload)?,
                request.created_at,
            ),
        )?;
        events.push(created_event);

        let snapshot_boundary: i64 =
            tx.query_row("SELECT COALESCE(MAX(seq), 0) FROM event_log", [], |row| {
                row.get(0)
            })?;
        let source_events = {
            let mut stmt = tx.prepare(
                "SELECT seq, kind, bot_id, thread_id, payload, created_at,
                        copied_from_source_thread_id, copied_from_source_seq
                 FROM event_log
                 WHERE thread_id = ?1 AND seq <= ?2
                 ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map(
                params![source.id().as_str(), snapshot_boundary],
                raw_event_row,
            )?;
            let raw = rows.collect::<Result<Vec<_>, _>>()?;
            drop(stmt);
            raw.into_iter()
                .map(decode_event_row)
                .collect::<Result<Vec<_>, _>>()?
        };
        // Source-local stream ordinals: copied_from.source_seq is the source
        // Thread's process-local thread_seq semantics, never storage global seq
        // (see ADR-0024). Legacy storage persists ordered thread events, so the
        // ordinal in stored thread order is the closest deterministic mapping.
        let source_local_seqs: HashMap<u64, u64> = source_events
            .iter()
            .enumerate()
            .map(|(index, event)| (event.seq, u64::try_from(index + 1).unwrap_or(u64::MAX)))
            .collect();
        let mut delivered_ids: HashSet<String> = HashSet::new();
        for event in &source_events {
            if event.kind == EventKind::InboxDelivered
                && let Some(id) = event.payload.get("inbox_id").and_then(Value::as_str)
            {
                delivered_ids.insert(id.to_owned());
            }
        }

        let mut fork_ids = ForkIdMap::default();
        let mut copied_count = 0_u32;
        let mut first_source_seq = None;
        let mut last_source_seq = None;
        let mut open_tool_calls: Vec<(u64, String, String)> = Vec::new(); // (seq, call_id, tool_name)
        let mut terminal_tool_calls: HashSet<String> = HashSet::new();
        let mut requested_turns: Vec<RequestedTurn> = Vec::new();
        let mut responded_turns: HashSet<String> = HashSet::new();
        let mut failed_turns: HashSet<String> = HashSet::new();
        let mut checkpointed_turns: HashSet<String> = HashSet::new();
        let mut referenced_job_ids: Vec<String> = Vec::new();
        let mut job_snapshots: BTreeMap<String, JobSnapshot> = BTreeMap::new();

        for event in &source_events {
            let include = match event.kind {
                EventKind::ThreadCreated
                | EventKind::ThreadForked
                | EventKind::ThreadTerminated
                | EventKind::ThreadDeleted
                | EventKind::BotDeleted
                | EventKind::InboxCancelled
                | EventKind::InboxDeliveryChanged => false,
                EventKind::InboxEnqueued => event
                    .payload
                    .get("item")
                    .and_then(|item| item.get("id"))
                    .and_then(Value::as_str)
                    .is_some_and(|id| delivered_ids.contains(id)),
                EventKind::InboxDelivered => event
                    .payload
                    .get("inbox_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| delivered_ids.contains(id)),
                _ => true,
            };
            if !include {
                continue;
            }
            match event.kind {
                EventKind::ToolCallStarted => {
                    let call_id = event
                        .payload
                        .get("call_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let tool_name = event
                        .payload
                        .get("tool_name")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    open_tool_calls.push((event.seq, call_id, tool_name));
                }
                EventKind::ToolCallCompleted | EventKind::ToolCallFailed => {
                    if let Some(call_id) = event.payload.get("call_id").and_then(Value::as_str) {
                        terminal_tool_calls.insert(call_id.to_owned());
                    }
                }
                EventKind::ModelRequested => {
                    let source_turn = event
                        .payload
                        .get("turn_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let source_trigger = event
                        .payload
                        .get("trigger_message_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let source_reply = event
                        .payload
                        .get("reply_message_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let mapped_turn = fork_ids.map_turn(&source_turn, ids)?.to_string();
                    let mapped_reply = fork_ids.map_message(&source_reply, ids)?.to_string();
                    let mapped_trigger = fork_ids.map_message(&source_trigger, ids)?;
                    let mut mapped_message_ids = Vec::new();
                    if let Some(list) = event.payload.get("message_ids").and_then(Value::as_array) {
                        for value in list {
                            if let Some(id) = value.as_str() {
                                mapped_message_ids.push(fork_ids.map_message(id, ids)?.to_string());
                            }
                        }
                    }
                    requested_turns.push((
                        event.seq,
                        source_turn,
                        mapped_turn,
                        mapped_trigger.to_string(),
                        mapped_reply,
                        mapped_message_ids,
                    ));
                }
                EventKind::ModelResponded => {
                    if let Some(turn_id) = event.payload.get("turn_id").and_then(Value::as_str) {
                        responded_turns.insert(turn_id.to_owned());
                    }
                }
                EventKind::ModelFailed => {
                    if let Some(turn_id) = event.payload.get("turn_id").and_then(Value::as_str) {
                        failed_turns.insert(turn_id.to_owned());
                    }
                }
                EventKind::StepCheckpointed => {
                    if let Some(turn_id) = event.payload.get("turn_id").and_then(Value::as_str) {
                        checkpointed_turns.insert(turn_id.to_owned());
                    }
                }
                EventKind::JobStarted => {
                    if let Some(job_id) = event.payload.get("job_id").and_then(Value::as_str) {
                        if !referenced_job_ids.iter().any(|existing| existing == job_id) {
                            referenced_job_ids.push(job_id.to_owned());
                        }
                        if let Some(turn_id) = event.payload.get("turn_id").and_then(Value::as_str)
                        {
                            job_snapshots.insert(
                                job_id.to_owned(),
                                (
                                    event
                                        .payload
                                        .get("tool_name")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned(),
                                    event
                                        .payload
                                        .get("job_type")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_owned(),
                                    "running".to_owned(),
                                    event
                                        .payload
                                        .get("child_thread_id")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned),
                                    event
                                        .payload
                                        .get("description")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned),
                                ),
                            );
                            let _ = turn_id;
                        }
                    }
                }
                EventKind::JobCompleted => {
                    if let Some(job_id) = event.payload.get("job_id").and_then(Value::as_str)
                        && let Some(snapshot) = job_snapshots.get_mut(job_id)
                    {
                        snapshot.2 = event
                            .payload
                            .get("status")
                            .and_then(Value::as_str)
                            .unwrap_or("cancelled")
                            .to_owned();
                    }
                }
                _ => {}
            }
            let transformed = transform_fork_payload(
                event.kind,
                event.payload.clone(),
                &mut fork_ids,
                &fork_thread_id,
                ids,
            )?;
            let copied = append_event_tx(
                &tx,
                NewEvent {
                    kind: event.kind,
                    bot_id: bot_id.clone(),
                    thread_id: Some(fork_thread_id.clone()),
                    payload: transformed,
                    created_at: event.created_at,
                    copied_from: Some(CopiedFrom {
                        source_thread_id: source.id().clone(),
                        source_seq: source_local_seqs.get(&event.seq).copied().unwrap_or(0),
                    }),
                },
            )?;
            events.push(copied);
            copied_count += 1;
            let local_seq = source_local_seqs.get(&event.seq).copied().unwrap_or(0);
            first_source_seq.get_or_insert(local_seq);
            last_source_seq = Some(local_seq);
        }

        // Tail cancellation for tools that were still started in copied history.
        let mut open_tools: Vec<(u64, String, String)> = open_tool_calls
            .into_iter()
            .filter(|(_, call_id, _)| !terminal_tool_calls.contains(call_id))
            .collect();
        open_tools.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        for (_, call_id, tool_name) in open_tools {
            let parsed_call = payload::parse_tool_call_id(&call_id)?;
            let failed = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::ToolCallFailed,
                    bot_id.clone(),
                    Some(fork_thread_id.clone()),
                    payload_value(&ToolCallFailedPayload {
                        call_id: call_id.clone(),
                        error: ErrorPayload::from_domain(&ErrorInfo::non_retryable(
                            "cancelled",
                            "Tool call cancelled during fork",
                        )),
                    })?,
                    request.created_at,
                ),
            )?;
            events.push(failed);
            let result_message_id = ids.next_message_id();
            let result_message = tool_result_message(
                result_message_id,
                &fork_thread_id,
                &tool_name,
                &parsed_call,
                "Tool call cancelled",
                true,
                request.created_at,
            );
            let result_event = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::MessageAppended,
                    bot_id.clone(),
                    Some(fork_thread_id.clone()),
                    payload_value(&MessagePayload::from_domain(&result_message)?)?,
                    request.created_at,
                ),
            )?;
            events.push(result_event);
        }
        // Close unresponded model requests in copied history.
        let mut unresponded: Vec<&RequestedTurn> = requested_turns
            .iter()
            .filter(|(_, source_turn, _, _, _, _)| {
                !responded_turns.contains(source_turn) && !failed_turns.contains(source_turn)
            })
            .collect();
        unresponded.sort_by_key(|entry| entry.0);
        for (_, _, mapped_turn, mapped_trigger, mapped_reply, _) in unresponded {
            let failed = append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::ModelFailed,
                    bot_id.clone(),
                    Some(fork_thread_id.clone()),
                    payload_value(&ModelFailedPayload {
                        turn_id: mapped_turn.clone(),
                        trigger_message_id: mapped_trigger.clone(),
                        reply_message_id: mapped_reply.clone(),
                        error: ErrorPayload::from_domain(&ErrorInfo::non_retryable(
                            "cancelled",
                            "Model request cancelled during fork",
                        )),
                    })?,
                    request.created_at,
                ),
            )?;
            events.push(failed);
        }
        // Close responded tool phases that never checkpointed.
        let mut incomplete_responded: Vec<&RequestedTurn> = requested_turns
            .iter()
            .filter(|(_, source_turn, _, _, _, _)| {
                responded_turns.contains(source_turn)
                    && !failed_turns.contains(source_turn)
                    && !checkpointed_turns.contains(source_turn)
            })
            .collect();
        incomplete_responded.sort_by_key(|entry| entry.0);
        for (_, _, mapped_turn, _, mapped_reply, mapped_message_ids) in incomplete_responded {
            let consumed = consumed_ids_for_turn(&tx, &fork_thread_id, mapped_message_ids)?;
            let checkpoint = append_step_checkpoint_tx(
                &tx,
                &bot_id,
                &fork_thread_id,
                StepCheckpointInput {
                    turn_id: payload::parse_turn_id(mapped_turn)?,
                    reply_message_id: payload::parse_message_id(mapped_reply)?,
                    consumed_message_ids: consumed,
                },
                request.created_at,
            )?;
            events.push(checkpoint);
        }

        let boundary_source_seq = last_source_seq.unwrap_or(0);
        let mut referenced_jobs = Vec::new();
        for job_id in &referenced_job_ids {
            let row = query_background_job_conn(&tx, &payload::parse_tool_call_id(job_id)?)?;
            if let Some(job) = row {
                referenced_jobs.push(ReferencedBackgroundJobPayload {
                    job_id: job.job_id.to_string(),
                    call_id: job.call_id.to_string(),
                    tool_name: job.tool_name,
                    job_type: match job.job_type {
                        JobType::Shell => JobTypePayload::Shell,
                        JobType::Subagent => JobTypePayload::Subagent,
                    },
                    status: job.status.as_str().to_owned(),
                    child_thread_id: job.child_thread_id.map(|id| id.to_string()),
                    description: job.description,
                });
            } else if let Some((tool_name, job_type, status, child, description)) =
                job_snapshots.get(job_id)
            {
                referenced_jobs.push(ReferencedBackgroundJobPayload {
                    job_id: job_id.clone(),
                    call_id: job_id.clone(),
                    tool_name: tool_name.clone(),
                    job_type: if job_type == "shell" {
                        JobTypePayload::Shell
                    } else {
                        JobTypePayload::Subagent
                    },
                    status: status.clone(),
                    child_thread_id: child.clone(),
                    description: description.clone(),
                });
            }
        }
        let forked_payload = ThreadForkedPayload {
            source_thread_id: source.id().to_string(),
            boundary: ThreadForkedBoundaryPayload {
                source_seq: boundary_source_seq,
            },
            referenced_background_jobs: referenced_jobs.clone(),
            copied: Some(ThreadForkedCopiedPayload {
                event_count: copied_count,
                first_source_seq,
                last_source_seq,
            }),
        };
        let forked_event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ThreadForked,
                bot_id.clone(),
                Some(fork_thread_id.clone()),
                payload_value(&forked_payload)?,
                request.created_at,
            ),
        )?;
        events.push(forked_event);

        let hint_message_id = ids.next_message_id();
        let snapshot_json = serde_json::to_string(
            &referenced_jobs
                .iter()
                .map(|job| {
                    json!({
                        "job_id": job.job_id,
                        "call_id": job.call_id,
                        "tool_name": job.tool_name,
                        "job_type": match job.job_type {
                            JobTypePayload::Shell => "shell",
                            JobTypePayload::Subagent => "subagent",
                        },
                        "status": job.status,
                        "child_thread_id": job.child_thread_id,
                        "description": job.description,
                    })
                })
                .collect::<Vec<_>>(),
        )?;
        let hint_text = format!(
            "<agos_forked source_thread_id=\"{}\" source_seq=\"{}\">\nThis thread was forked from {} at source sequence {}. The copied history is read-only context. Background tasks referenced in the copied history belong to the source thread and are not copied or run in this thread; their completion notifications will not be delivered here. Check the source thread or start new work to obtain their results.\n\nReferenced source background jobs: {}\n</agos_forked>",
            source.id(),
            boundary_source_seq,
            source.id(),
            boundary_source_seq,
            snapshot_json
        );
        let hint_metadata = json!({
            "kind": "agos_forked",
            "source_thread_id": source.id().to_string(),
            "source_seq": boundary_source_seq,
            "referenced_background_jobs": referenced_jobs
                .iter()
                .map(|job| {
                    json!({
                        "job_id": job.job_id,
                        "call_id": job.call_id,
                        "tool_name": job.tool_name,
                        "job_type": match job.job_type {
                            JobTypePayload::Shell => "shell",
                            JobTypePayload::Subagent => "subagent",
                        },
                        "status": job.status,
                        "child_thread_id": job.child_thread_id,
                        "description": job.description,
                    })
                })
                .collect::<Vec<_>>(),
        })
        .to_string();
        let hint_item = InboxItem::new(
            hint_message_id.clone(),
            InboxItemType::Synthetic,
            DeliveryMode::Steer,
            false,
            MessageSource::System,
            vec![ContentBlock::text(&hint_text, Provenance::System)],
            hint_message_id.to_string(),
            Some(hint_metadata.clone()),
            request.created_at,
        );
        let hint_message = Message::from_parts(
            hint_message_id.clone(),
            fork_thread_id.clone(),
            Some(MessageItemType::Synthetic),
            MessageSource::System,
            vec![ContentBlock::text(&hint_text, Provenance::System)],
            false,
            hint_message_id.to_string(),
            Some(hint_metadata),
            request.created_at,
        );
        let enqueued = append_inbox_enqueued_tx(
            &tx,
            &bot_id,
            &fork_thread_id,
            &hint_item,
            request.created_at,
        )?;
        events.push(enqueued);
        let delivered = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::InboxDelivered,
                bot_id.clone(),
                Some(fork_thread_id.clone()),
                payload_value(&InboxDeliveredPayload {
                    inbox_id: hint_message_id.to_string(),
                    item_type: ItemTypePayload::Synthetic,
                    message: MessagePayload::from_domain(&hint_message)?,
                })?,
                request.created_at,
            ),
        )?;
        events.push(delivered);
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(ForkThreadOutcome {
            thread: fork_thread,
            boundary_source_seq,
            copied_event_count: copied_count,
            fork_hint_message_id: hint_message_id,
            events,
        })
    }

    /// Whether a Thread has unsettled active work (including wake events or
    /// live turns/tools/Jobs); settled/exhausted/completed Threads return false.
    pub fn thread_has_active_work(&self, thread_id: &ThreadId) -> Result<bool, StorageError> {
        let guard = self.lock()?;
        if load_thread(&guard, thread_id)?.is_none() {
            return Err(StorageError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            });
        }
        thread_has_active_work(&guard, thread_id)
    }

    // ---------------------------------------------------------------------
    // Startup restart recovery
    // ---------------------------------------------------------------------

    /// Run deterministic startup cleanup and resume planning in one transaction.
    // TODO(S3): legacy storage business orchestration retained; runtime path uses Thread/domain subscriber, remove/mark in WP-S3.
    pub fn recover_after_restart(
        &self,
        request: RestartRecoveryRequest,
        ids: &mut dyn IdGenerator,
    ) -> Result<RestartRecoveryReport, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = last_seq_tx(&tx)?;
        let threads = query_active_threads_ordered(&tx)?;
        let mut pre_states: HashMap<ThreadId, ThreadPreState> = HashMap::new();
        for thread in &threads {
            pre_states.insert(
                thread.id().clone(),
                inspect_thread_pre_recovery(&tx, thread.id())?,
            );
        }
        let mut events = Vec::new();
        for thread in &threads {
            let cleanup = cleanup_stale_tools_and_jobs_tx(&tx, thread, request.created_at, ids)?;
            events.extend(cleanup);
        }
        let mut closed_open_triggers: HashMap<ThreadId, MessageId> = HashMap::new();
        for thread in &threads {
            let (close_events, closed) =
                close_open_model_attempts_tx(&tx, thread, request.created_at)?;
            events.extend(close_events);
            if let Some(trigger) = closed {
                closed_open_triggers.insert(thread.id().clone(), trigger);
            }
        }
        for thread in &threads {
            let notifications =
                enqueue_missing_terminal_job_notifications_tx(&tx, thread, request.created_at)?;
            events.extend(notifications);
        }
        let mut resumed = Vec::new();
        let mut exhausted = Vec::new();
        for thread in &threads {
            if thread.parent_thread_id().is_some() {
                continue;
            }
            if thread_interrupt_suspended_conn(&tx, thread.id())? {
                continue;
            }
            let pre = pre_states.get(thread.id()).cloned().unwrap_or_default();
            let trigger = if let Some(trigger) = closed_open_triggers.get(thread.id()) {
                Some(trigger.clone())
            } else if let Some((_, trigger)) = &pre.responded_incomplete {
                Some(trigger.clone())
            } else if let Some(trigger) = find_continuation_due_trigger(&tx, thread.id())? {
                Some(trigger)
            } else {
                find_unconsumed_delivered_trigger(&tx, thread.id())?
            };
            let Some(trigger) = trigger else {
                continue;
            };
            let already = self.resume_count_tx(&tx, thread.id(), &trigger)?;
            let attempt = already.saturating_add(1);
            if attempt > request.max_restart_resume_attempts {
                let turn_id = ids.next_turn_id();
                let reply_message_id = ids.next_message_id();
                let event = append_model_failed_tx(
                    &tx,
                    thread.bot_id(),
                    thread.id(),
                    &turn_id,
                    &trigger,
                    &reply_message_id,
                    &ErrorInfo::non_retryable(
                        "resume_exhausted",
                        "Execution was interrupted repeatedly and will not be resumed automatically.",
                    ),
                    request.created_at,
                )?;
                events.push(event.clone());
                exhausted.push(ResumeExhaustedReport {
                    thread_id: thread.id().clone(),
                    trigger_message_id: trigger,
                    turn_id,
                    reply_message_id,
                    event,
                });
            } else {
                let mut resume_events = Vec::new();
                let resumed_event = append_event_tx(
                    &tx,
                    NewEvent::new(
                        EventKind::TurnResumed,
                        thread.bot_id().clone(),
                        Some(thread.id().clone()),
                        payload_value(&TurnResumedPayload {
                            trigger_message_id: trigger.to_string(),
                            attempt,
                        })?,
                        request.created_at,
                    ),
                )?;
                resume_events.push(resumed_event.clone());
                let notice_id = ids.next_message_id();
                let notice_text = "The server restarted while you were working. Continue from where you left off without repeating completed work.";
                let notice_metadata = json!({"notice": "restart"}).to_string();
                let notice_item = InboxItem::new(
                    notice_id.clone(),
                    InboxItemType::Synthetic,
                    DeliveryMode::Steer,
                    true,
                    MessageSource::System,
                    vec![ContentBlock::text(notice_text, Provenance::System)],
                    notice_id.to_string(),
                    Some(notice_metadata),
                    request.created_at,
                );
                let notice_event = append_inbox_enqueued_tx(
                    &tx,
                    thread.bot_id(),
                    thread.id(),
                    &notice_item,
                    request.created_at,
                )?;
                resume_events.push(notice_event);
                events.extend(resume_events.clone());
                resumed.push(ResumeReport {
                    thread_id: thread.id().clone(),
                    trigger_message_id: trigger,
                    attempt,
                    notice_message_id: notice_id,
                    events: resume_events,
                });
            }
        }
        let mut runnable_thread_ids = Vec::new();
        for thread in &threads {
            if thread.parent_thread_id().is_some() {
                continue;
            }
            if !pending_waking_inbox_conn(&tx, thread.id())?.is_empty() {
                runnable_thread_ids.push(thread.id().clone());
            }
        }
        validate_transaction_invariants(&tx, previous)?;
        tx.commit()?;
        Ok(RestartRecoveryReport {
            events,
            resumed,
            exhausted,
            runnable_thread_ids,
        })
    }

    /// Read a complete read-only recovery snapshot for one Thread.
    pub fn thread_recovery_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<ThreadRecoverySnapshot, StorageError> {
        self.check_fault("thread_recovery_snapshot")?;
        let guard = self.lock()?;
        let thread = load_thread(&guard, thread_id)?.ok_or_else(|| StorageError::NotFound {
            entity: "thread",
            id: thread_id.to_string(),
        })?;
        let mut stmt = guard.prepare(
            "SELECT messages.id, messages.first_seq, messages.message_json
             FROM thread_history JOIN messages ON messages.id = thread_history.message_id
             WHERE thread_history.thread_id = ?1
             ORDER BY thread_history.seq ASC",
        )?;
        let rows = stmt.query_map(params![thread_id.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let raw_messages = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        let mut messages = Vec::new();
        let mut message_first_seqs = std::collections::BTreeMap::new();
        for (id, seq, json) in raw_messages {
            let message = decode_message_json(&json)?;
            let message_id = payload::parse_message_id(&id)?;
            message_first_seqs.insert(message_id, u64_from_i64(seq)?);
            messages.push(message);
        }
        let pending_inbox = query_inbox_pending(&guard, thread_id)?
            .into_iter()
            .map(|entry| entry.item)
            .collect();
        let tool_calls = query_tool_calls(
            &guard,
            "WHERE thread_id = ?1 ORDER BY rowid ASC",
            params![thread_id.as_str()],
        )?;
        let jobs = query_background_jobs(
            &guard,
            &BackgroundJobQuery {
                thread_id: Some(thread_id.clone()),
                ..BackgroundJobQuery::default()
            },
        )?;
        let mut turns = Vec::new();
        for row in query_turn_rows(&guard, thread_id)? {
            let failed_error = row
                .error_json
                .as_deref()
                .map(|json| -> Result<ErrorInfo, StorageError> {
                    let payload: ErrorPayload = serde_json::from_str(json)?;
                    payload.into_domain()
                })
                .transpose()?;
            turns.push(RecoveryTurn {
                turn_id: payload::parse_turn_id(&row.turn_id)?,
                trigger_message_id: payload::parse_message_id(&row.trigger_message_id)?,
                reply_message_id: payload::parse_message_id(&row.reply_message_id)?,
                message_ids: row
                    .message_ids_json
                    .as_deref()
                    .map(parse_message_id_list_json)
                    .transpose()?
                    .unwrap_or_default(),
                requested_seq: row.requested_seq.map(u64_from_i64).transpose()?,
                responded_seq: row.responded_seq.map(u64_from_i64).transpose()?,
                failed_seq: row.failed_seq.map(u64_from_i64).transpose()?,
                failed_error,
                checkpointed_seq: row.checkpointed_seq.map(u64_from_i64).transpose()?,
            });
        }
        let checkpoints = query_checkpoints(&guard, thread_id, false)?
            .into_iter()
            .map(|checkpoint| RecoveryCheckpoint {
                turn_id: checkpoint.turn_id,
                reply_message_id: checkpoint.reply_message_id,
                consumed_message_ids: checkpoint.consumed_message_ids,
            })
            .collect();
        let mut resume_counts = std::collections::BTreeMap::new();
        let mut resume_max_seqs = std::collections::BTreeMap::new();
        {
            let mut stmt = guard.prepare(
                "SELECT trigger_message_id, COUNT(*), MAX(seq)
                 FROM turn_resumes WHERE thread_id = ?1 GROUP BY trigger_message_id",
            )?;
            let rows = stmt.query_map(params![thread_id.as_str()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            })?;
            for row in rows {
                let (trigger, count, max_seq) = row?;
                let trigger = payload::parse_message_id(&trigger)?;
                resume_counts.insert(
                    trigger.clone(),
                    u32::try_from(count).map_err(|_| {
                        StorageError::InvalidEvent("resume count overflow".to_owned())
                    })?,
                );
                if let Some(seq) = max_seq {
                    resume_max_seqs.insert(trigger, u64_from_i64(seq)?);
                }
            }
        }
        let latest_interrupt_seq = latest_interruption_seq(&guard, thread_id)?;
        let terminal_error = match latest_terminal_error_info(&guard, thread_id)? {
            Some((error_seq, error)) => Some(RecoveryTerminalError {
                error,
                target_message_id: next_user_message_after(&guard, thread_id, error_seq)?,
            }),
            None => None,
        };
        let interrupted_suspended = thread_interrupt_suspended_conn(&guard, thread_id)?;
        let steer_changed_inbox_ids = inbox_steer_changed_ids(&guard, thread_id)?
            .into_iter()
            .map(|id| payload::parse_message_id(&id))
            .collect::<Result<Vec<_>, _>>()?;
        let stored_events = read_events_with_conn(
            &guard,
            &EventQuery {
                thread_id: Some(thread_id.clone()),
                ..EventQuery::default()
            },
        )?;
        let events = stored_events
            .into_iter()
            .enumerate()
            .map(|(index, event)| -> Result<EventEnvelope, StorageError> {
                Ok(EventEnvelope {
                    thread_seq: u64::try_from(index + 1).map_err(|_| {
                        StorageError::InvalidEvent("thread history sequence overflow".to_owned())
                    })?,
                    kind: event.kind,
                    bot_id: event.bot_id,
                    thread_id: event.thread_id,
                    payload: payload::parse_event_payload(event.kind, &event.payload)?,
                    created_at: event.created_at,
                    copied_from: event.copied_from,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ThreadRecoverySnapshot {
            thread,
            messages,
            events,
            message_first_seqs,
            pending_inbox,
            tool_calls,
            jobs,
            turns,
            checkpoints,
            resume_counts,
            resume_max_seqs,
            latest_interrupt_seq,
            terminal_error,
            interrupted_suspended,
            steer_changed_inbox_ids,
        })
    }

    fn resume_count_tx(
        &self,
        conn: &Connection,
        thread_id: &ThreadId,
        trigger: &MessageId,
    ) -> Result<u32, StorageError> {
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM turn_resumes WHERE thread_id = ?1 AND trigger_message_id = ?2",
            params![thread_id.as_str(), trigger.as_str()],
            |row| row.get(0),
        )?;
        u32::try_from(count)
            .map_err(|_| StorageError::InvalidEvent("resume count overflow".to_owned()))
    }

    // ---------------------------------------------------------------------
    // Projection rebuild and diagnostics
    // ---------------------------------------------------------------------

    /// Clear all derived views and replay the event log to rebuild them.
    pub fn rebuild_projections(&self) -> Result<RebuildReport, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "DELETE FROM checkpoints;
             DELETE FROM model_responses;
             DELETE FROM model_requests;
             DELETE FROM turn_resumes;
             DELETE FROM execution_interruptions;
             DELETE FROM wake_signals;
             DELETE FROM turns;
             DELETE FROM thread_history;
             DELETE FROM messages;
             DELETE FROM inbox_items;
             DELETE FROM tool_calls;
             DELETE FROM background_jobs;
             DELETE FROM job_completion_meta;
             DELETE FROM job_wait_consumed;
             DELETE FROM fork_state;
             DELETE FROM fork_records;
             DELETE FROM threads;
             DELETE FROM bots;",
        )?;

        let raw_events = {
            let mut stmt = tx.prepare(
                "SELECT seq, kind, bot_id, thread_id, payload, created_at,
                        copied_from_source_thread_id, copied_from_source_seq
                 FROM event_log ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map([], raw_event_row)?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let mut replayed = 0_u64;
        for raw in raw_events {
            let (
                seq,
                kind,
                bot_id,
                thread_id,
                payload,
                created_at,
                copied_source_thread,
                copied_source_seq,
            ) = raw;
            let seq_u64 = u64_from_i64(seq)?;
            let kind = parse_event_kind(&kind)?;
            let bot_id = payload::parse_bot_id(&bot_id)?;
            let thread_id = thread_id
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?;
            let payload: Value = serde_json::from_str(&payload)?;
            let created_at = Timestamp::from_unix_millis(u64_from_i64(created_at)?);
            let copied_from = match (copied_source_thread, copied_source_seq) {
                (None, None) => None,
                (Some(source_thread), Some(source_seq)) => Some(CopiedFrom {
                    source_thread_id: payload::parse_thread_id(&source_thread)?,
                    source_seq: u64_from_i64(source_seq)?,
                }),
                _ => {
                    return Err(StorageError::InvalidEvent(
                        "copied_from columns are only partially populated".to_owned(),
                    ));
                }
            };
            let parsed = payload::parse_event_payload(kind, &payload)?;
            apply_projection(
                &tx,
                seq_u64,
                &bot_id,
                thread_id.as_ref(),
                parsed,
                created_at,
                copied_from.as_ref(),
            )?;
            replayed += 1;
        }
        validate_global_invariants(&tx)?;
        tx.commit()?;
        Ok(RebuildReport {
            events_replayed: replayed,
        })
    }
}

// =========================================================================
// Internal helpers
// =========================================================================

type RequestedTurn = (u64, String, String, String, String, Vec<String>);
type JobSnapshot = (String, String, String, Option<String>, Option<String>);

type RawEventRow = (
    i64,
    String,
    String,
    Option<String>,
    String,
    i64,
    Option<String>,
    Option<i64>,
);

fn raw_event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawEventRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
    ))
}

fn decode_event_row(raw: RawEventRow) -> Result<StoredEvent, StorageError> {
    let (seq, kind, bot_id, thread_id, payload, created_at, copied_thread, copied_seq) = raw;
    let payload: Value = serde_json::from_str(&payload)?;
    let copied_from = match (copied_thread, copied_seq) {
        (None, None) => None,
        (Some(source_thread), Some(source_seq)) => Some(CopiedFrom {
            source_thread_id: payload::parse_thread_id(&source_thread)?,
            source_seq: u64_from_i64(source_seq)?,
        }),
        _ => {
            return Err(StorageError::InvalidEvent(
                "copied_from columns are only partially populated".to_owned(),
            ));
        }
    };
    Ok(StoredEvent {
        seq: u64_from_i64(seq)?,
        kind: parse_event_kind(&kind)?,
        bot_id: payload::parse_bot_id(&bot_id)?,
        thread_id: thread_id
            .as_deref()
            .map(payload::parse_thread_id)
            .transpose()?,
        payload,
        created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
        copied_from,
    })
}

fn read_events_with_conn(
    conn: &Connection,
    query: &EventQuery,
) -> Result<Vec<StoredEvent>, StorageError> {
    let bot_id = query.bot_id.as_ref().map(ToString::to_string);
    let thread_id = query.thread_id.as_ref().map(ToString::to_string);
    let after_seq = query.after_seq.unwrap_or(0);
    let after_seq = u64_to_i64(after_seq)?;
    let limit = query
        .limit
        .map(|limit| {
            i64::try_from(limit)
                .map_err(|_| StorageError::InvalidArgument("limit out of range".to_owned()))
        })
        .transpose()?;
    let mut stmt = conn.prepare(
        "SELECT seq, kind, bot_id, thread_id, payload, created_at,
                copied_from_source_thread_id, copied_from_source_seq
         FROM event_log
         WHERE (?1 IS NULL OR bot_id = ?1)
           AND (?2 IS NULL OR thread_id = ?2)
           AND seq > ?3
         ORDER BY seq ASC
         LIMIT COALESCE(?4, -1)",
    )?;
    let rows = stmt.query_map(params![bot_id, thread_id, after_seq, limit], raw_event_row)?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter().map(decode_event_row).collect()
}

fn last_seq_conn(conn: &Connection) -> Result<u64, StorageError> {
    let seq: i64 = conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM event_log", [], |row| {
        row.get(0)
    })?;
    u64_from_i64(seq)
}

fn last_seq_tx(tx: &Transaction<'_>) -> Result<u64, StorageError> {
    let seq: i64 = tx.query_row("SELECT COALESCE(MAX(seq), 0) FROM event_log", [], |row| {
        row.get(0)
    })?;
    u64_from_i64(seq)
}

fn append_event_tx(tx: &Transaction<'_>, event: NewEvent) -> Result<StoredEvent, StorageError> {
    let parsed = payload::parse_event_payload(event.kind, &event.payload)?;
    let next_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM event_log",
        [],
        |row| row.get(0),
    )?;
    let seq = u64_from_i64(next_seq)?;
    let created_at = crate::projection::ts_to_i64(event.created_at)?;
    let payload_json = serde_json::to_string(&event.payload)?;
    let (copied_thread, copied_seq) = match &event.copied_from {
        Some(copied) => (
            Some(copied.source_thread_id.as_str().to_owned()),
            Some(u64_to_i64(copied.source_seq)?),
        ),
        None => (None, None),
    };
    tx.execute(
        "INSERT INTO event_log
         (seq, kind, bot_id, thread_id, payload, created_at,
          copied_from_source_thread_id, copied_from_source_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            next_seq,
            event.kind.as_str(),
            event.bot_id.as_str(),
            event.thread_id.as_ref().map(ThreadId::as_str),
            payload_json,
            created_at,
            copied_thread,
            copied_seq
        ],
    )?;
    apply_projection(
        tx,
        seq,
        &event.bot_id,
        event.thread_id.as_ref(),
        parsed,
        event.created_at,
        event.copied_from.as_ref(),
    )?;
    Ok(StoredEvent {
        seq,
        kind: event.kind,
        bot_id: event.bot_id,
        thread_id: event.thread_id,
        payload: event.payload,
        created_at: event.created_at,
        copied_from: event.copied_from,
    })
}

fn payload_value<T: serde::Serialize>(value: &T) -> Result<Value, StorageError> {
    Ok(serde_json::to_value(value)?)
}

fn decode_bot_row(row: (String, Option<String>, i64, String, i64)) -> Result<Bot, StorageError> {
    let (id, name, priority, status, created_at) = row;
    let id = payload::parse_bot_id(&id)?;
    let priority = u8::try_from(priority)
        .map_err(|_| StorageError::InvalidEvent(format!("invalid bot priority {priority}")))?;
    let status = BotStatus::parse(&status).map_err(StorageError::InvalidEvent)?;
    Ok(Bot::from_parts(
        id,
        name,
        priority,
        status,
        Timestamp::from_unix_millis(u64_from_i64(created_at)?),
    ))
}

fn load_bot(conn: &Connection, bot_id: &BotId) -> Result<Option<Bot>, StorageError> {
    let row = conn
        .query_row(
            "SELECT id, name, priority, status, created_at FROM bots WHERE id = ?1",
            params![bot_id.as_str()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .optional()?;
    row.map(decode_bot_row).transpose()
}

fn decode_thread_row(
    row: (
        String,
        String,
        Option<String>,
        Option<String>,
        i64,
        String,
        i64,
    ),
) -> Result<Thread, StorageError> {
    let (id, bot_id, title, parent, priority, status, created_at) = row;
    let id = payload::parse_thread_id(&id)?;
    let bot_id = payload::parse_bot_id(&bot_id)?;
    let parent = parent
        .as_deref()
        .map(payload::parse_thread_id)
        .transpose()?;
    let priority = u8::try_from(priority)
        .map_err(|_| StorageError::InvalidEvent(format!("invalid thread priority {priority}")))?;
    let status = ThreadStatus::parse(&status).map_err(StorageError::InvalidEvent)?;
    Ok(Thread::from_parts(
        id,
        bot_id,
        title,
        parent,
        priority,
        status,
        Timestamp::from_unix_millis(u64_from_i64(created_at)?),
    ))
}

fn load_thread(conn: &Connection, thread_id: &ThreadId) -> Result<Option<Thread>, StorageError> {
    let row = conn
        .query_row(
            "SELECT id, bot_id, title, parent_thread_id, priority, status, created_at
             FROM threads WHERE id = ?1",
            params![thread_id.as_str()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            },
        )
        .optional()?;
    row.map(decode_thread_row).transpose()
}

fn list_threads_conn(conn: &Connection, bot_id: &BotId) -> Result<Vec<Thread>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT id, bot_id, title, parent_thread_id, priority, status, created_at
         FROM threads WHERE bot_id = ?1 ORDER BY created_seq ASC",
    )?;
    let rows = stmt.query_map(params![bot_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, i64>(6)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter().map(decode_thread_row).collect()
}

fn load_bot_status(conn: &Connection, bot_id: &BotId) -> Result<(String, u8), StorageError> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT status, priority FROM bots WHERE id = ?1",
            params![bot_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (status, priority) = row.ok_or_else(|| StorageError::NotFound {
        entity: "bot",
        id: bot_id.to_string(),
    })?;
    let priority = u8::try_from(priority)
        .map_err(|_| StorageError::InvalidEvent(format!("invalid bot priority {priority}")))?;
    Ok((status, priority))
}

fn ensure_thread_active_for_write(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<BotId, StorageError> {
    let Some(thread) = load_thread(conn, thread_id)? else {
        return Err(StorageError::NotFound {
            entity: "thread",
            id: thread_id.to_string(),
        });
    };
    if thread.status() != ThreadStatus::Active {
        return Err(StorageError::Conflict(format!(
            "thread {thread_id} is {}",
            thread.status().as_str()
        )));
    }
    let (bot_status, _) = load_bot_status(conn, thread.bot_id())?;
    if bot_status != "active" {
        return Err(StorageError::Conflict(format!(
            "bot {} is deleted",
            thread.bot_id()
        )));
    }
    Ok(thread.bot_id().clone())
}

fn load_message_by_id(
    conn: &Connection,
    message_id: &str,
) -> Result<Option<Message>, StorageError> {
    let json: Option<String> = conn
        .query_row(
            "SELECT message_json FROM messages WHERE id = ?1",
            params![message_id],
            |row| row.get(0),
        )
        .optional()?;
    json.as_deref().map(decode_message_json).transpose()
}

fn decode_message_json(json: &str) -> Result<Message, StorageError> {
    let payload: MessagePayload = serde_json::from_str(json)?;
    payload.into_domain()
}

fn thread_history_conn(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<Message>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT messages.message_json
         FROM thread_history JOIN messages ON messages.id = thread_history.message_id
         WHERE thread_history.thread_id = ?1
         ORDER BY thread_history.seq ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| row.get::<_, String>(0))?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.iter().map(|json| decode_message_json(json)).collect()
}

fn message_item_type(item_type: InboxItemType) -> MessageItemType {
    match item_type {
        InboxItemType::User => MessageItemType::User,
        InboxItemType::Synthetic => MessageItemType::Synthetic,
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
        effective_dedup_key_string(&item.dedup_key, item.id.as_str()),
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
        effective_dedup_key_string(message.dedup_key(), message.id().as_str()),
        message.metadata().map(str::to_owned),
        message.created_at(),
    )
}

fn ensure_same_inbox_content(
    incoming: &InboxItem,
    existing: &InboxItem,
) -> Result<(), StorageError> {
    let incoming_dedup = effective_dedup_key_string(&incoming.dedup_key, incoming.id.as_str());
    let metadata_matches =
        payload::metadata_json_equal(existing.metadata.as_deref(), incoming.metadata.as_deref())?;
    if existing.source != incoming.source
        || existing.content != incoming.content
        || existing.wake != incoming.wake
        || existing.dedup_key != incoming_dedup
        || !metadata_matches
    {
        return Err(StorageError::Conflict(format!(
            "inbox item {} already exists with different idempotency fields",
            incoming.id
        )));
    }
    Ok(())
}

fn ensure_same_message_content(
    incoming: &InboxItem,
    message: &Message,
) -> Result<(), StorageError> {
    let incoming_dedup = effective_dedup_key_string(&incoming.dedup_key, incoming.id.as_str());
    let existing_dedup = effective_dedup_key_string(message.dedup_key(), message.id().as_str());
    let metadata_matches =
        payload::metadata_json_equal(message.metadata(), incoming.metadata.as_deref())?;
    if message.source() != &incoming.source
        || message.content() != incoming.content.as_slice()
        || message.wake() != incoming.wake
        || existing_dedup != incoming_dedup
        || !metadata_matches
    {
        return Err(StorageError::Conflict(format!(
            "message {} already exists with different idempotency fields",
            incoming.id
        )));
    }
    Ok(())
}

fn query_inbox_row_by_id(
    conn: &Connection,
    inbox_id: &MessageId,
) -> Result<Option<(String, String, String)>, StorageError> {
    Ok(conn
        .query_row(
            "SELECT thread_id, item_type, item_json FROM inbox_items WHERE id = ?1",
            params![inbox_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?)
}

fn query_inbox_row_by_dedup(
    conn: &Connection,
    thread_id: &ThreadId,
    dedup_key: &str,
) -> Result<Option<(String, String, String)>, StorageError> {
    Ok(conn
        .query_row(
            "SELECT id, thread_id, item_json FROM inbox_items
             WHERE thread_id = ?1 AND dedup_key = ?2",
            params![thread_id.as_str(), dedup_key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?)
}

fn query_message_by_dedup(
    conn: &Connection,
    thread_id: &ThreadId,
    dedup_key: &str,
) -> Result<Option<Message>, StorageError> {
    let json: Option<String> = conn
        .query_row(
            "SELECT message_json FROM messages
             WHERE thread_id = ?1 AND dedup_key = ?2 AND item_type IS NOT NULL",
            params![thread_id.as_str(), dedup_key],
            |row| row.get(0),
        )
        .optional()?;
    json.as_deref().map(decode_message_json).transpose()
}

fn load_pending_inbox_item(
    conn: &Connection,
    thread_id: &ThreadId,
    inbox_id: &MessageId,
) -> Result<InboxItem, StorageError> {
    let item_json: Option<String> = conn
        .query_row(
            "SELECT item_json FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
            params![inbox_id.as_str(), thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let item_json = item_json.ok_or_else(|| {
        StorageError::Conflict(format!(
            "inbox item {inbox_id} is not pending in thread {thread_id}"
        ))
    })?;
    let payload: InboxItemPayload = serde_json::from_str(&item_json)?;
    payload.into_domain()
}

fn query_inbox_pending(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<InboxEntry>, StorageError> {
    let bot_id: Option<String> = conn
        .query_row(
            "SELECT bot_id FROM threads WHERE id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(bot_id) = bot_id else {
        return Err(StorageError::NotFound {
            entity: "thread",
            id: thread_id.to_string(),
        });
    };
    let bot_id = payload::parse_bot_id(&bot_id)?;
    let mut stmt = conn.prepare(
        "SELECT enqueue_seq, item_json FROM inbox_items
         WHERE thread_id = ?1 ORDER BY enqueue_seq ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter()
        .map(|(seq, item_json)| {
            let payload: InboxItemPayload = serde_json::from_str(&item_json)?;
            Ok(InboxEntry {
                enqueue_seq: u64_from_i64(seq)?,
                bot_id: bot_id.clone(),
                item: payload.into_domain()?,
            })
        })
        .collect()
}

fn append_inbox_enqueued_tx(
    tx: &Transaction<'_>,
    bot_id: &BotId,
    thread_id: &ThreadId,
    item: &InboxItem,
    created_at: Timestamp,
) -> Result<StoredEvent, StorageError> {
    let mut normalized = item.clone();
    normalized.dedup_key =
        effective_dedup_key_string(&normalized.dedup_key, normalized.id.as_str());
    append_event_tx(
        tx,
        NewEvent::new(
            EventKind::InboxEnqueued,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&InboxEnqueuedPayload {
                item: InboxItemPayload::from_domain(&normalized)?,
            })?,
            created_at,
        ),
    )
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

fn append_step_checkpoint_tx(
    tx: &Transaction<'_>,
    bot_id: &BotId,
    thread_id: &ThreadId,
    input: StepCheckpointInput,
    created_at: Timestamp,
) -> Result<StoredEvent, StorageError> {
    append_event_tx(
        tx,
        NewEvent::new(
            EventKind::StepCheckpointed,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&StepCheckpointPayload {
                turn_id: input.turn_id.to_string(),
                reply_message_id: input.reply_message_id.to_string(),
                consumed_message_ids: input
                    .consumed_message_ids
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
            })?,
            created_at,
        ),
    )
}

#[allow(clippy::too_many_arguments)]
fn append_model_failed_tx(
    tx: &Transaction<'_>,
    bot_id: &BotId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    trigger_message_id: &MessageId,
    reply_message_id: &MessageId,
    error: &ErrorInfo,
    created_at: Timestamp,
) -> Result<StoredEvent, StorageError> {
    append_event_tx(
        tx,
        NewEvent::new(
            EventKind::ModelFailed,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&ModelFailedPayload {
                turn_id: turn_id.to_string(),
                trigger_message_id: trigger_message_id.to_string(),
                reply_message_id: reply_message_id.to_string(),
                error: ErrorPayload::from_domain(error),
            })?,
            created_at,
        ),
    )
}

fn load_tool_call_thread(
    conn: &Connection,
    call_id: &ToolCallId,
) -> Result<(BotId, ThreadId), StorageError> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT bot_id, thread_id FROM tool_calls WHERE call_id = ?1",
            params![call_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (bot_id, thread_id) = row.ok_or_else(|| StorageError::NotFound {
        entity: "tool_call",
        id: call_id.to_string(),
    })?;
    Ok((
        payload::parse_bot_id(&bot_id)?,
        payload::parse_thread_id(&thread_id)?,
    ))
}

fn validate_tool_result_message(
    message: &Message,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    expected_is_error: bool,
) -> Result<(), StorageError> {
    if message.thread_id() != thread_id {
        return Err(StorageError::InvalidEvent(format!(
            "tool result message thread {} does not match {thread_id}",
            message.thread_id()
        )));
    }
    if message.item_type().is_some() {
        return Err(StorageError::InvalidEvent(
            "tool result message must have item_type null".to_owned(),
        ));
    }
    if message.wake() {
        return Err(StorageError::InvalidEvent(
            "tool result message must have wake=false".to_owned(),
        ));
    }
    if message.dedup_key() != call_id.as_str() {
        return Err(StorageError::InvalidEvent(format!(
            "tool result message dedup_key {} must equal call_id {call_id}",
            message.dedup_key()
        )));
    }
    if message.content().len() != 1 {
        return Err(StorageError::InvalidEvent(
            "tool result message must contain exactly one ToolResult block".to_owned(),
        ));
    }
    let MessageSource::Tool { name: source_name } = message.source() else {
        return Err(StorageError::InvalidEvent(
            "tool result message source must be tool {name}".to_owned(),
        ));
    };
    let ContentBlock::ToolResult {
        call_id: block_call,
        is_error,
        provenance,
        ..
    } = &message.content()[0]
    else {
        return Err(StorageError::InvalidEvent(
            "tool result message must contain a ToolResult block".to_owned(),
        ));
    };
    let Provenance::Tool {
        name: provenance_name,
    } = provenance
    else {
        return Err(StorageError::InvalidEvent(
            "tool result message ToolResult provenance must be tool {name}".to_owned(),
        ));
    };
    if source_name != provenance_name || source_name.is_empty() {
        return Err(StorageError::InvalidEvent(
            "tool result message source and provenance tool names must match".to_owned(),
        ));
    }
    if block_call != call_id || *is_error != expected_is_error {
        return Err(StorageError::InvalidEvent(
            "tool result message block does not match call_id/is_error".to_owned(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_tool_completed_tx(
    tx: &Transaction<'_>,
    bot_id: &BotId,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    status: ToolCompletionStatus,
    result: Option<Value>,
    error: Option<ErrorInfo>,
    duration_ms: u64,
    result_message: &Message,
    created_at: Timestamp,
) -> Result<(StoredEvent, StoredEvent), StorageError> {
    let is_error = status == ToolCompletionStatus::Error;
    validate_tool_result_message(result_message, thread_id, call_id, is_error)?;
    if !is_error && error.is_some() {
        return Err(StorageError::InvalidEvent(
            "tool.call.completed status ok must have error null".to_owned(),
        ));
    }
    if is_error && error.is_none() {
        return Err(StorageError::InvalidEvent(
            "tool.call.completed status error requires error details".to_owned(),
        ));
    }
    let terminal = append_event_tx(
        tx,
        NewEvent::new(
            EventKind::ToolCallCompleted,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&ToolCallCompletedPayload {
                call_id: call_id.to_string(),
                status: match status {
                    ToolCompletionStatus::Ok => ToolCompletedStatusPayload::Ok,
                    ToolCompletionStatus::Error => ToolCompletedStatusPayload::Error,
                },
                result: result.map(value_to_json),
                error: error.as_ref().map(ErrorPayload::from_domain),
                duration_ms,
            })?,
            created_at,
        ),
    )?;
    let result_event = append_event_tx(
        tx,
        NewEvent::new(
            EventKind::MessageAppended,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&MessagePayload::from_domain(result_message)?)?,
            created_at,
        ),
    )?;
    Ok((terminal, result_event))
}

fn append_tool_failed_tx(
    tx: &Transaction<'_>,
    bot_id: &BotId,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    error: &ErrorInfo,
    result_message: &Message,
    created_at: Timestamp,
) -> Result<(StoredEvent, StoredEvent), StorageError> {
    validate_tool_result_message(result_message, thread_id, call_id, true)?;
    let terminal = append_event_tx(
        tx,
        NewEvent::new(
            EventKind::ToolCallFailed,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&ToolCallFailedPayload {
                call_id: call_id.to_string(),
                error: ErrorPayload::from_domain(error),
            })?,
            created_at,
        ),
    )?;
    let result_event = append_event_tx(
        tx,
        NewEvent::new(
            EventKind::MessageAppended,
            bot_id.clone(),
            Some(thread_id.clone()),
            payload_value(&MessagePayload::from_domain(result_message)?)?,
            created_at,
        ),
    )?;
    Ok((terminal, result_event))
}

fn query_tool_call(
    conn: &Connection,
    call_id: &ToolCallId,
) -> Result<Option<ToolCallRecord>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT call_id, bot_id, thread_id, turn_id, reply_message_id, provider_call_id,
                tool_name, input_json, idempotency_key, status, result_json, error_json,
                started_at, finished_at
         FROM tool_calls WHERE call_id = ?1",
    )?;
    let row = stmt
        .query_row(params![call_id.as_str()], decode_tool_call_row)
        .optional()?;
    row.transpose()
}

fn query_tool_call_by_rowid(
    conn: &Connection,
    rowid: i64,
) -> Result<Option<ToolCallRecord>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT call_id, bot_id, thread_id, turn_id, reply_message_id, provider_call_id,
                tool_name, input_json, idempotency_key, status, result_json, error_json,
                started_at, finished_at
         FROM tool_calls WHERE rowid = ?1",
    )?;
    let row = stmt
        .query_row(params![rowid], decode_tool_call_row)
        .optional()?;
    row.transpose()
}

fn decode_tool_call_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<ToolCallRecord, StorageError>> {
    let call_id = row.get::<_, String>(0)?;
    let bot_id = row.get::<_, String>(1)?;
    let thread_id = row.get::<_, String>(2)?;
    let turn_id = row.get::<_, String>(3)?;
    let reply_message_id = row.get::<_, String>(4)?;
    let provider_call_id = row.get::<_, Option<String>>(5)?;
    let tool_name = row.get::<_, String>(6)?;
    let input_json = row.get::<_, String>(7)?;
    let idempotency_key = row.get::<_, String>(8)?;
    let status = row.get::<_, String>(9)?;
    let result_json = row.get::<_, Option<String>>(10)?;
    let error_json = row.get::<_, Option<String>>(11)?;
    let started_at = row.get::<_, i64>(12)?;
    let finished_at = row.get::<_, Option<i64>>(13)?;
    Ok((|| {
        Ok(ToolCallRecord {
            call_id: payload::parse_tool_call_id(&call_id)?,
            bot_id: payload::parse_bot_id(&bot_id)?,
            thread_id: payload::parse_thread_id(&thread_id)?,
            turn_id: payload::parse_turn_id(&turn_id)?,
            reply_message_id: payload::parse_message_id(&reply_message_id)?,
            provider_call_id,
            tool_name,
            input_json,
            idempotency_key,
            status: ToolCallStatus::parse(&status).map_err(StorageError::InvalidEvent)?,
            result_json,
            error_json,
            started_at: Timestamp::from_unix_millis(u64_from_i64(started_at)?),
            finished_at: finished_at
                .map(u64_from_i64)
                .transpose()?
                .map(Timestamp::from_unix_millis),
        })
    })())
}

fn query_tool_calls<P: rusqlite::Params>(
    conn: &Connection,
    where_clause: &str,
    params: P,
) -> Result<Vec<ToolCallRecord>, StorageError> {
    let sql = format!(
        "SELECT call_id, bot_id, thread_id, turn_id, reply_message_id, provider_call_id,
                tool_name, input_json, idempotency_key, status, result_json, error_json,
                started_at, finished_at
         FROM tool_calls {where_clause}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params, decode_tool_call_row)?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter().collect()
}

const JOB_COLUMNS: &str = "job_id, bot_id, thread_id, call_id, turn_id, reply_message_id, \
job_started_seq, tool_name, job_type, description, input_json, child_thread_id, status, \
background, notification_id, notification_state, result_json, output_json, error_json, \
timeout, started_at, completed_at";

fn decode_job_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<BackgroundJobRecord, StorageError>> {
    let job_id = row.get::<_, String>(0)?;
    let bot_id = row.get::<_, String>(1)?;
    let thread_id = row.get::<_, String>(2)?;
    let call_id = row.get::<_, String>(3)?;
    let turn_id = row.get::<_, String>(4)?;
    let reply_message_id = row.get::<_, String>(5)?;
    let job_started_seq = row.get::<_, i64>(6)?;
    let tool_name = row.get::<_, String>(7)?;
    let job_type = row.get::<_, String>(8)?;
    let description = row.get::<_, Option<String>>(9)?;
    let input_json = row.get::<_, String>(10)?;
    let child_thread_id = row.get::<_, Option<String>>(11)?;
    let status = row.get::<_, String>(12)?;
    let background = row.get::<_, i64>(13)?;
    let notification_id = row.get::<_, Option<String>>(14)?;
    let notification_state = row.get::<_, String>(15)?;
    let result_json = row.get::<_, Option<String>>(16)?;
    let output_json = row.get::<_, Option<String>>(17)?;
    let error_json = row.get::<_, Option<String>>(18)?;
    let timeout = row.get::<_, Option<i64>>(19)?;
    let started_at = row.get::<_, i64>(20)?;
    let completed_at = row.get::<_, Option<i64>>(21)?;
    Ok((|| {
        let timeout_bool = match timeout {
            None => None,
            Some(0) => Some(false),
            Some(1) => Some(true),
            Some(other) => {
                return Err(StorageError::InvalidEvent(format!(
                    "invalid background_jobs.timeout value {other}"
                )));
            }
        };
        Ok(BackgroundJobRecord {
            job_id: payload::parse_tool_call_id(&job_id)?,
            bot_id: payload::parse_bot_id(&bot_id)?,
            thread_id: payload::parse_thread_id(&thread_id)?,
            call_id: payload::parse_tool_call_id(&call_id)?,
            turn_id: payload::parse_turn_id(&turn_id)?,
            reply_message_id: payload::parse_message_id(&reply_message_id)?,
            job_started_seq: u64_from_i64(job_started_seq)?,
            tool_name,
            job_type: JobType::parse(&job_type).map_err(StorageError::InvalidEvent)?,
            description,
            input_json,
            child_thread_id: child_thread_id
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?,
            status: JobStatus::parse(&status).map_err(StorageError::InvalidEvent)?,
            background: background != 0,
            notification_id: notification_id
                .as_deref()
                .map(payload::parse_message_id)
                .transpose()?,
            notification_state: NotificationState::parse(&notification_state)
                .map_err(StorageError::InvalidEvent)?,
            result_json,
            output_json,
            error_json,
            timeout: timeout_bool,
            started_at: Timestamp::from_unix_millis(u64_from_i64(started_at)?),
            completed_at: completed_at
                .map(u64_from_i64)
                .transpose()?
                .map(Timestamp::from_unix_millis),
        })
    })())
}

fn query_background_job_conn(
    conn: &Connection,
    job_id: &ToolCallId,
) -> Result<Option<BackgroundJobRecord>, StorageError> {
    let sql = format!("SELECT {JOB_COLUMNS} FROM background_jobs WHERE job_id = ?1");
    let mut stmt = conn.prepare(&sql)?;
    let row = stmt
        .query_row(params![job_id.as_str()], decode_job_row)
        .optional()?;
    match row {
        Some(result) => result.map(Some),
        None => Ok(None),
    }
}

fn query_background_jobs(
    conn: &Connection,
    query: &BackgroundJobQuery,
) -> Result<Vec<BackgroundJobRecord>, StorageError> {
    let mut sql = format!("SELECT {JOB_COLUMNS} FROM background_jobs");
    let mut clauses = Vec::new();
    let mut values: Vec<rusqlite::types::Value> = Vec::new();
    if let Some(thread_id) = &query.thread_id {
        clauses.push("thread_id = ?");
        values.push(rusqlite::types::Value::Text(thread_id.to_string()));
    }
    if let Some(turn_id) = &query.turn_id {
        clauses.push("turn_id = ?");
        values.push(rusqlite::types::Value::Text(turn_id.to_string()));
    }
    if let Some(reply) = &query.reply_message_id {
        clauses.push("reply_message_id = ?");
        values.push(rusqlite::types::Value::Text(reply.to_string()));
    }
    if let Some(call_id) = &query.call_id {
        clauses.push("call_id = ?");
        values.push(rusqlite::types::Value::Text(call_id.to_string()));
    }
    if let Some(seq) = query.job_started_seq {
        clauses.push("job_started_seq = ?");
        values.push(rusqlite::types::Value::Integer(u64_to_i64(seq)?));
    }
    if let Some(state) = query.notification_state {
        clauses.push("notification_state = ?");
        values.push(rusqlite::types::Value::Text(state.as_str().to_owned()));
    }
    if let Some(status) = query.status {
        clauses.push("status = ?");
        values.push(rusqlite::types::Value::Text(status.as_str().to_owned()));
    }
    if let Some(background) = query.background {
        clauses.push("background = ?");
        values.push(rusqlite::types::Value::Integer(i64::from(background)));
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY job_started_seq ASC, job_id ASC");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(values.iter()), decode_job_row)?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter().collect()
}

fn query_model_trace(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<ModelTraceEntry>, StorageError> {
    let mut entries = Vec::new();
    let mut req_stmt = conn.prepare(
        "SELECT seq, bot_id, thread_id, turn_id, trigger_message_id, reply_message_id,
                message_ids_json, created_at
         FROM model_requests WHERE thread_id = ?1 ORDER BY seq ASC",
    )?;
    let req_rows = req_stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, i64>(7)?,
        ))
    })?;
    let raw_reqs = req_rows.collect::<Result<Vec<_>, _>>()?;
    drop(req_stmt);
    for (
        seq,
        bot_id,
        thread_id,
        turn_id,
        trigger_message_id,
        reply_message_id,
        message_ids_json,
        created_at,
    ) in raw_reqs
    {
        entries.push(ModelTraceEntry::Request(ModelRequestEntry {
            seq: u64_from_i64(seq)?,
            bot_id: payload::parse_bot_id(&bot_id)?,
            thread_id: payload::parse_thread_id(&thread_id)?,
            turn_id: payload::parse_turn_id(&turn_id)?,
            trigger_message_id: payload::parse_message_id(&trigger_message_id)?,
            reply_message_id: payload::parse_message_id(&reply_message_id)?,
            message_ids: parse_message_id_list_json(&message_ids_json)?,
            created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
        }));
    }
    let mut resp_stmt = conn.prepare(
        "SELECT seq, bot_id, thread_id, turn_id, reply_message_id, content_json,
                finish_reason, usage_json, created_at
         FROM model_responses WHERE thread_id = ?1 ORDER BY seq ASC",
    )?;
    let resp_rows = resp_stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, i64>(8)?,
        ))
    })?;
    let raw_resps = resp_rows.collect::<Result<Vec<_>, _>>()?;
    drop(resp_stmt);
    for (
        seq,
        bot_id,
        thread_id,
        turn_id,
        reply_message_id,
        content_json,
        finish_reason,
        usage_json,
        created_at,
    ) in raw_resps
    {
        let content_payload: Vec<ContentBlockPayload> = serde_json::from_str(&content_json)?;
        let content = content_payload
            .into_iter()
            .map(ContentBlockPayload::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        let finish_reason = finish_reason.parse::<FinishReason>().map_err(|error| {
            StorageError::InvalidEvent(format!("invalid stored finish_reason: {error}"))
        })?;
        let usage = usage_json
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()?;
        entries.push(ModelTraceEntry::Response(ModelResponseEntry {
            seq: u64_from_i64(seq)?,
            bot_id: payload::parse_bot_id(&bot_id)?,
            thread_id: payload::parse_thread_id(&thread_id)?,
            turn_id: payload::parse_turn_id(&turn_id)?,
            reply_message_id: payload::parse_message_id(&reply_message_id)?,
            content,
            finish_reason,
            usage,
            created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
        }));
    }
    entries.sort_by_key(ModelTraceEntry::seq);
    Ok(entries)
}

fn query_checkpoints(
    conn: &Connection,
    thread_id: &ThreadId,
    latest_only: bool,
) -> Result<Vec<StepCheckpoint>, StorageError> {
    let sql = if latest_only {
        "SELECT seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json, created_at
         FROM checkpoints WHERE thread_id = ?1 ORDER BY seq DESC LIMIT 1"
    } else {
        "SELECT seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json, created_at
         FROM checkpoints WHERE thread_id = ?1 ORDER BY seq ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, i64>(6)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter()
        .map(
            |(seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json, created_at)| {
                Ok(StepCheckpoint {
                    seq: u64_from_i64(seq)?,
                    bot_id: payload::parse_bot_id(&bot_id)?,
                    thread_id: payload::parse_thread_id(&thread_id)?,
                    turn_id: payload::parse_turn_id(&turn_id)?,
                    reply_message_id: payload::parse_message_id(&reply_message_id)?,
                    consumed_message_ids: parse_message_id_list_json(&consumed_json)?,
                    created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
                })
            },
        )
        .collect()
}

fn parse_message_id_list_json(value: &str) -> Result<Vec<MessageId>, StorageError> {
    let ids: Vec<String> = serde_json::from_str(value)?;
    ids.into_iter()
        .map(|id| payload::parse_message_id(&id))
        .collect()
}

/// Render the deterministic `<agos_error_context>` annotation for a terminal error.
pub fn render_error_context(error: &ErrorInfo) -> String {
    // Fixed key order and compact deterministic JSON.
    let body = serde_json::to_string(&json!({
        "agos_code": error.agos_code,
        "message": error.message,
        "retryable": false,
    }))
    .expect("serializing error context cannot fail");
    format!("<agos_error_context>{body}</agos_error_context>")
}

fn latest_terminal_error_info(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<(u64, ErrorInfo)>, StorageError> {
    let row: Option<(i64, String)> = conn
        .query_row(
            "SELECT failed_seq, error_json FROM turns
             WHERE thread_id = ?1 AND failed_seq IS NOT NULL
             ORDER BY failed_seq DESC LIMIT 1",
            params![thread_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((seq, error_json)) = row else {
        return Ok(None);
    };
    let payload: ErrorPayload = serde_json::from_str(&error_json)?;
    Ok(Some((u64_from_i64(seq)?, payload.into_domain()?)))
}

fn next_user_message_after(
    conn: &Connection,
    thread_id: &ThreadId,
    after_seq: u64,
) -> Result<Option<MessageId>, StorageError> {
    let id: Option<String> = conn
        .query_row(
            "SELECT id FROM messages
             WHERE thread_id = ?1 AND item_type = 'user' AND first_seq > ?2
             ORDER BY first_seq ASC LIMIT 1",
            params![thread_id.as_str(), u64_to_i64(after_seq)?],
            |row| row.get(0),
        )
        .optional()?;
    id.as_deref().map(payload::parse_message_id).transpose()
}

fn latest_interruption_seq(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<u64>, StorageError> {
    let seq: Option<i64> = conn
        .query_row(
            "SELECT MAX(seq) FROM execution_interruptions WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    seq.map(u64_from_i64).transpose()
}

fn latest_wake_signal_seq(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<u64>, StorageError> {
    let seq: Option<i64> = conn
        .query_row(
            "SELECT MAX(seq) FROM wake_signals WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    seq.map(u64_from_i64).transpose()
}

fn thread_interrupt_suspended_conn(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<bool, StorageError> {
    let last_interrupt = latest_interruption_seq(conn, thread_id)?;
    let last_wake = latest_wake_signal_seq(conn, thread_id)?;
    Ok(matches!(
        (last_interrupt, last_wake),
        (Some(i), w) if w.is_none_or(|w| w <= i)
    ))
}

fn inbox_steer_changed_ids(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<HashSet<String>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT payload FROM event_log
         WHERE thread_id = ?1 AND kind = 'inbox.delivery.changed'
         ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| row.get::<_, String>(0))?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    let mut ids = HashSet::new();
    for payload in raw {
        let value: Value = serde_json::from_str(&payload)?;
        if value.get("delivery").and_then(Value::as_str) == Some("steer")
            && let Some(inbox_id) = value.get("inbox_id").and_then(Value::as_str)
        {
            ids.insert(inbox_id.to_owned());
        }
    }
    Ok(ids)
}

fn pending_waking_inbox_conn(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<InboxEntry>, StorageError> {
    let pending = query_inbox_pending(conn, thread_id)?;
    if thread_interrupt_suspended_conn(conn, thread_id)? {
        return Ok(Vec::new());
    }
    let steer_changed = inbox_steer_changed_ids(conn, thread_id)?;
    let mut waking = Vec::new();
    for entry in pending {
        let woke_by_steer_control = entry.item.delivery == DeliveryMode::Steer
            && steer_changed.contains(entry.item.id.as_str());
        if entry.item.wake || woke_by_steer_control {
            waking.push(entry);
        }
    }
    Ok(waking)
}

#[allow(clippy::too_many_arguments)]
fn build_job_notification_item(
    job: &BackgroundJobRecord,
    status: JobStatus,
    output: Option<&str>,
    error: Option<&ErrorInfo>,
    timeout: Option<bool>,
    result: Option<&Value>,
    notification_id: MessageId,
    wake: bool,
    created_at: Timestamp,
    restart_cancel: bool,
) -> Result<InboxItem, StorageError> {
    let input: Value = serde_json::from_str(&job.input_json).unwrap_or_else(|_| json!({}));
    let command = input
        .get("command")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let description = job
        .description
        .clone()
        .or_else(|| {
            input
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_default();
    let agent = input
        .get("agent")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let state = match status {
        JobStatus::Completed => "completed",
        JobStatus::Error => "error",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Running => "running",
    };
    let body = match status {
        JobStatus::Completed => output.unwrap_or("").to_owned(),
        JobStatus::Error => error
            .map(|error| error.message.clone())
            .unwrap_or_else(|| "Job failed".to_owned()),
        JobStatus::Cancelled => {
            if restart_cancel {
                match job.job_type {
                    JobType::Shell => "Command cancelled because the server restarted".to_owned(),
                    JobType::Subagent => "Subagent cancelled".to_owned(),
                }
            } else {
                match job.job_type {
                    JobType::Shell => "Command cancelled".to_owned(),
                    JobType::Subagent => "Subagent cancelled".to_owned(),
                }
            }
        }
        JobStatus::Running => String::new(),
    };
    let (source, provenance, text, metadata) = match job.job_type {
        JobType::Shell => {
            let text = format!(
                "<shell id=\"{}\" state=\"{}\" command=\"{}\">\n{}\n</shell>",
                job.job_id, state, command, body
            );
            let truncated = result
                .and_then(|value| value.get("truncated"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let exit = result
                .and_then(|value| value.get("exit"))
                .and_then(Value::as_i64);
            let signal = result
                .and_then(|value| value.get("signal"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let timeout_flag = timeout.or_else(|| {
                result
                    .and_then(|value| value.get("timeout"))
                    .and_then(Value::as_bool)
            });
            let metadata = json!({
                "source": "shell",
                "shellID": job.job_id.to_string(),
                "jobID": job.job_id.to_string(),
                "state": state,
                "truncated": truncated,
                "exit": exit,
                "signal": signal,
                "timeout": timeout_flag,
            });
            (
                MessageSource::Tool {
                    name: job.tool_name.clone(),
                },
                Provenance::Tool {
                    name: job.tool_name.clone(),
                },
                text,
                metadata,
            )
        }
        JobType::Subagent => {
            let child = job
                .child_thread_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default();
            let text = format!(
                "<subagent threadID=\"{}\" state=\"{}\" description=\"{}\">\n{}\n</subagent>",
                child, state, description, body
            );
            let source = match &job.child_thread_id {
                Some(thread_id) => MessageSource::Subthread {
                    thread_id: thread_id.clone(),
                },
                None => MessageSource::System,
            };
            let metadata = json!({
                "source": "subagent",
                "childThreadID": job.child_thread_id.as_ref().map(ToString::to_string),
                "agent": agent,
                "state": state,
            });
            (source, Provenance::System, text, metadata)
        }
    };
    let metadata_string = serde_json::to_string(&metadata)?;
    Ok(InboxItem::new(
        notification_id.clone(),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        wake,
        source,
        vec![ContentBlock::text(text, provenance)],
        notification_id.to_string(),
        Some(metadata_string),
        created_at,
    ))
}

fn running_result_for_job(job: &BackgroundJobRecord) -> (Value, String) {
    match job.job_type {
        JobType::Shell => {
            let output = format!("Command moved to the background (shell ID: {})", job.job_id);
            (
                json!({
                    "status": "running",
                    "output": output,
                    "truncated": false,
                    "shellID": job.job_id.to_string(),
                }),
                output,
            )
        }
        JobType::Subagent => {
            let output = "Subagent moved to the background".to_owned();
            (
                json!({
                    "status": "running",
                    "thread_id": job.child_thread_id.as_ref().map(ToString::to_string),
                    "output": output,
                }),
                output,
            )
        }
    }
}

// Type-safe aliases used by the high-level methods.
fn enqueue_notification_tx(
    tx: &Transaction<'_>,
    job: &BackgroundJobRecord,
    status: JobStatus,
    wake: bool,
    restart_cancel: bool,
    created_at: Timestamp,
) -> Result<Option<StoredEvent>, StorageError> {
    let Some(notification_id) = job.notification_id.clone() else {
        return Ok(None);
    };
    if job.notification_state != NotificationState::Pending {
        return Ok(None);
    }
    let existing_inbox: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM inbox_items WHERE id = ?1",
            params![notification_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let existing_message: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM messages WHERE id = ?1",
            params![notification_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing_inbox.is_some() || existing_message.is_some() {
        return Ok(None);
    }
    let result = job.result()?;
    let output = job.output()?;
    let error = job.error()?;
    let item = build_job_notification_item(
        job,
        status,
        output.as_deref(),
        error.as_ref(),
        job.timeout,
        result.as_ref(),
        notification_id,
        wake,
        created_at,
        restart_cancel,
    )?;
    Ok(Some(append_inbox_enqueued_tx(
        tx,
        &job.bot_id,
        &job.thread_id,
        &item,
        created_at,
    )?))
}

fn query_threads_by_bot(conn: &Connection, bot_id: &BotId) -> Result<Vec<Thread>, StorageError> {
    list_threads_conn(conn, bot_id)
}

fn children_map(threads: &[Thread]) -> HashMap<String, Vec<Thread>> {
    let mut map: HashMap<String, Vec<Thread>> = HashMap::new();
    for thread in threads {
        if let Some(parent) = thread.parent_thread_id() {
            map.entry(parent.to_string())
                .or_default()
                .push(thread.clone());
        }
    }
    for children in map.values_mut() {
        children.sort_by(|a, b| a.id().as_str().cmp(b.id().as_str()));
    }
    map
}

fn collect_subtree_preorder<F>(
    conn: &Connection,
    root_id: &ThreadId,
    filter: F,
) -> Result<Vec<Thread>, StorageError>
where
    F: Fn(ThreadStatus) -> bool,
{
    let root = load_thread(conn, root_id)?.ok_or_else(|| StorageError::NotFound {
        entity: "thread",
        id: root_id.to_string(),
    })?;
    let threads = query_threads_by_bot(conn, root.bot_id())?;
    let children = children_map(&threads);
    let mut out = Vec::new();
    fn visit<F: Fn(ThreadStatus) -> bool>(
        thread: &Thread,
        children: &HashMap<String, Vec<Thread>>,
        filter: &F,
        out: &mut Vec<Thread>,
    ) {
        if filter(thread.status()) {
            out.push(thread.clone());
        }
        if let Some(kids) = children.get(thread.id().as_str()) {
            for kid in kids {
                visit(kid, children, filter, out);
            }
        }
    }
    visit(&root, &children, &filter, &mut out);
    Ok(out)
}

fn collect_forest_preorder<F>(
    conn: &Connection,
    bot_id: &BotId,
    filter: F,
) -> Result<Vec<Thread>, StorageError>
where
    F: Fn(ThreadStatus) -> bool,
{
    let threads = query_threads_by_bot(conn, bot_id)?;
    let children = children_map(&threads);
    let mut roots: Vec<Thread> = threads
        .iter()
        .filter(|thread| thread.parent_thread_id().is_none())
        .cloned()
        .collect();
    roots.sort_by(|a, b| a.id().as_str().cmp(b.id().as_str()));
    let mut out = Vec::new();
    fn visit<F: Fn(ThreadStatus) -> bool>(
        thread: &Thread,
        children: &HashMap<String, Vec<Thread>>,
        filter: &F,
        out: &mut Vec<Thread>,
    ) {
        if !filter(thread.status()) {
            return;
        }
        out.push(thread.clone());
        if let Some(kids) = children.get(thread.id().as_str()) {
            for kid in kids {
                visit(kid, children, filter, out);
            }
        }
    }
    for root in &roots {
        visit(root, &children, &filter, &mut out);
    }
    Ok(out)
}

fn query_turn_rows(conn: &Connection, thread_id: &ThreadId) -> Result<Vec<TurnRow>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT turn_id, trigger_message_id, reply_message_id, message_ids_json,
                requested_seq, responded_seq, failed_seq, checkpointed_seq, error_json
         FROM turns WHERE thread_id = ?1
         ORDER BY COALESCE(requested_seq, failed_seq), turn_id ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok(TurnRow {
            turn_id: row.get(0)?,
            trigger_message_id: row.get(1)?,
            reply_message_id: row.get(2)?,
            message_ids_json: row.get(3)?,
            requested_seq: row.get(4)?,
            responded_seq: row.get(5)?,
            failed_seq: row.get(6)?,
            checkpointed_seq: row.get(7)?,
            error_json: row.get(8)?,
        })
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    Ok(raw)
}

struct TurnRow {
    turn_id: String,
    trigger_message_id: String,
    reply_message_id: String,
    message_ids_json: Option<String>,
    requested_seq: Option<i64>,
    responded_seq: Option<i64>,
    failed_seq: Option<i64>,
    checkpointed_seq: Option<i64>,
    error_json: Option<String>,
}

fn consumed_ids_for_turn(
    conn: &Connection,
    thread_id: &ThreadId,
    mapped_message_ids: &[String],
) -> Result<Vec<MessageId>, StorageError> {
    let mut out = Vec::new();
    for raw in mapped_message_ids {
        let id = payload::parse_message_id(raw)?;
        let item_type: Option<Option<String>> = conn
            .query_row(
                "SELECT item_type FROM messages WHERE id = ?1 AND thread_id = ?2",
                params![id.as_str(), thread_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if matches!(item_type, Some(Some(_))) && !out.contains(&id) {
            out.push(id);
        }
    }
    Ok(out)
}

fn close_tools_and_jobs_tx(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    bot_id: &BotId,
    created_at: Timestamp,
    ids: &mut dyn IdGenerator,
    emit_restart_notifications: bool,
) -> Result<Vec<StoredEvent>, StorageError> {
    let mut events = Vec::new();
    let mut closed_jobs: HashSet<String> = HashSet::new();
    let started_tools = query_tool_calls(
        tx,
        "WHERE thread_id = ?1 AND status = 'started' ORDER BY rowid ASC, call_id ASC",
        params![thread_id.as_str()],
    )?;
    for tool in started_tools {
        let failed = append_event_tx(
            tx,
            NewEvent::new(
                EventKind::ToolCallFailed,
                bot_id.clone(),
                Some(thread_id.clone()),
                payload_value(&ToolCallFailedPayload {
                    call_id: tool.call_id.to_string(),
                    error: ErrorPayload::from_domain(&ErrorInfo::non_retryable(
                        "cancelled",
                        "Tool call cancelled",
                    )),
                })?,
                created_at,
            ),
        )?;
        events.push(failed);
        let job: Option<BackgroundJobRecord> = tx
            .query_row(
                &format!("SELECT {JOB_COLUMNS} FROM background_jobs WHERE job_id = ?1"),
                params![tool.call_id.as_str()],
                decode_job_row,
            )
            .optional()?
            .transpose()?;
        if let Some(job) = job
            && job.status == JobStatus::Running
        {
            let completed = append_job_completed_tx(
                tx,
                &job,
                JobStatus::Cancelled,
                None,
                None,
                Some(ErrorInfo::non_retryable("cancelled", "Job cancelled")),
                None,
                false,
                created_at,
            )?;
            events.push(completed);
            closed_jobs.insert(job.job_id.to_string());
            if emit_restart_notifications && job.notification_id.is_some() {
                let updated = query_background_job_conn(tx, &job.job_id)?;
                if let Some(updated) = updated
                    && let Some(event) = enqueue_notification_tx(
                        tx,
                        &updated,
                        JobStatus::Cancelled,
                        false,
                        true,
                        created_at,
                    )?
                {
                    events.push(event);
                }
            }
        }
        let result_message_id = ids.next_message_id();
        let result_message = tool_result_message(
            result_message_id,
            thread_id,
            &tool.tool_name,
            &tool.call_id,
            "Tool call cancelled",
            true,
            created_at,
        );
        let message_event = append_event_tx(
            tx,
            NewEvent::new(
                EventKind::MessageAppended,
                bot_id.clone(),
                Some(thread_id.clone()),
                payload_value(&MessagePayload::from_domain(&result_message)?)?,
                created_at,
            ),
        )?;
        events.push(message_event);
    }
    let remaining_jobs = query_background_jobs(
        tx,
        &BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            status: Some(JobStatus::Running),
            ..BackgroundJobQuery::default()
        },
    )?;
    for job in remaining_jobs {
        if closed_jobs.contains(job.job_id.as_str()) {
            continue;
        }
        let completed = append_job_completed_tx(
            tx,
            &job,
            JobStatus::Cancelled,
            None,
            None,
            Some(ErrorInfo::non_retryable("cancelled", "Job cancelled")),
            None,
            false,
            created_at,
        )?;
        events.push(completed);
        closed_jobs.insert(job.job_id.to_string());
        if emit_restart_notifications && job.notification_id.is_some() {
            let updated = query_background_job_conn(tx, &job.job_id)?;
            if let Some(updated) = updated
                && let Some(event) = enqueue_notification_tx(
                    tx,
                    &updated,
                    JobStatus::Cancelled,
                    false,
                    true,
                    created_at,
                )?
            {
                events.push(event);
            }
        }
    }
    Ok(events)
}

#[allow(clippy::too_many_arguments)]
fn append_job_completed_tx(
    tx: &Transaction<'_>,
    job: &BackgroundJobRecord,
    status: JobStatus,
    result: Option<Value>,
    output: Option<String>,
    error: Option<ErrorInfo>,
    timeout: Option<bool>,
    suppressed: bool,
    created_at: Timestamp,
) -> Result<StoredEvent, StorageError> {
    let status_payload = match status {
        JobStatus::Completed => JobCompletedStatusPayload::Completed,
        JobStatus::Error => JobCompletedStatusPayload::Error,
        JobStatus::Cancelled => JobCompletedStatusPayload::Cancelled,
        JobStatus::Running => {
            return Err(StorageError::InvalidArgument(
                "job completion status cannot be running".to_owned(),
            ));
        }
    };
    append_event_tx(
        tx,
        NewEvent::new(
            EventKind::JobCompleted,
            job.bot_id.clone(),
            Some(job.thread_id.clone()),
            payload_value(&JobCompletedPayload {
                job_id: job.job_id.to_string(),
                status: status_payload,
                result: result.map(value_to_json),
                output,
                error: error.as_ref().map(ErrorPayload::from_domain),
                timeout,
                notification_suppressed_by_wait: if suppressed { Some(true) } else { None },
            })?,
            created_at,
        ),
    )
}

fn close_thread_events_tx(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    bot_id: &BotId,
    created_at: Timestamp,
    ids: &mut dyn IdGenerator,
    include_checkpoint: bool,
) -> Result<(Vec<StoredEvent>, Vec<TurnId>), StorageError> {
    let mut events = close_tools_and_jobs_tx(tx, thread_id, bot_id, created_at, ids, false)?;
    let mut cancelled_open_turns = Vec::new();
    let rows = query_turn_rows(tx, thread_id)?;
    let mut responded_incomplete = Vec::new();
    for row in rows {
        let open_model =
            row.requested_seq.is_some() && row.responded_seq.is_none() && row.failed_seq.is_none();
        if open_model {
            let turn_id = payload::parse_turn_id(&row.turn_id)?;
            let trigger = payload::parse_message_id(&row.trigger_message_id)?;
            let reply = payload::parse_message_id(&row.reply_message_id)?;
            let event = append_model_failed_tx(
                tx,
                bot_id,
                thread_id,
                &turn_id,
                &trigger,
                &reply,
                &ErrorInfo::non_retryable("cancelled", "Model request cancelled"),
                created_at,
            )?;
            events.push(event);
            cancelled_open_turns.push(turn_id);
        } else if row.responded_seq.is_some()
            && row.failed_seq.is_none()
            && row.checkpointed_seq.is_none()
        {
            let turn_id = payload::parse_turn_id(&row.turn_id)?;
            cancelled_open_turns.push(turn_id);
            responded_incomplete.push(row);
        }
    }
    if include_checkpoint {
        for row in responded_incomplete {
            let mapped_ids: Vec<String> = match row.message_ids_json.as_deref() {
                Some(json) => serde_json::from_str::<Vec<String>>(json)?,
                None => Vec::new(),
            };
            let consumed = consumed_ids_for_turn(tx, thread_id, &mapped_ids)?;
            let checkpoint = append_step_checkpoint_tx(
                tx,
                bot_id,
                thread_id,
                StepCheckpointInput {
                    turn_id: payload::parse_turn_id(&row.turn_id)?,
                    reply_message_id: payload::parse_message_id(&row.reply_message_id)?,
                    consumed_message_ids: consumed,
                },
                created_at,
            )?;
            events.push(checkpoint);
        }
    }
    Ok((events, cancelled_open_turns))
}

fn cleanup_stale_tools_and_jobs_tx(
    tx: &Transaction<'_>,
    thread: &Thread,
    created_at: Timestamp,
    ids: &mut dyn IdGenerator,
) -> Result<Vec<StoredEvent>, StorageError> {
    let mut events =
        close_tools_and_jobs_tx(tx, thread.id(), thread.bot_id(), created_at, ids, true)?;
    let rows = query_turn_rows(tx, thread.id())?;
    for row in rows {
        if row.responded_seq.is_none() || row.failed_seq.is_some() || row.checkpointed_seq.is_some()
        {
            continue;
        }
        let started_for_turn = query_tool_calls(
            tx,
            "WHERE thread_id = ?1 AND turn_id = ?2 AND status = 'started'",
            params![thread.id().as_str(), row.turn_id.as_str()],
        )?;
        if !started_for_turn.is_empty() {
            continue;
        }
        let mapped_ids: Vec<String> = match row.message_ids_json.as_deref() {
            Some(json) => serde_json::from_str::<Vec<String>>(json)?,
            None => Vec::new(),
        };
        let consumed = consumed_ids_for_turn(tx, thread.id(), &mapped_ids)?;
        let checkpoint = append_step_checkpoint_tx(
            tx,
            thread.bot_id(),
            thread.id(),
            StepCheckpointInput {
                turn_id: payload::parse_turn_id(&row.turn_id)?,
                reply_message_id: payload::parse_message_id(&row.reply_message_id)?,
                consumed_message_ids: consumed,
            },
            created_at,
        )?;
        events.push(checkpoint);
    }
    Ok(events)
}

fn close_open_model_attempts_tx(
    tx: &Transaction<'_>,
    thread: &Thread,
    created_at: Timestamp,
) -> Result<(Vec<StoredEvent>, Option<MessageId>), StorageError> {
    let mut events = Vec::new();
    let mut trigger = None;
    for row in query_turn_rows(tx, thread.id())? {
        if row.requested_seq.is_some() && row.responded_seq.is_none() && row.failed_seq.is_none() {
            let turn_id = payload::parse_turn_id(&row.turn_id)?;
            let trigger_message_id = payload::parse_message_id(&row.trigger_message_id)?;
            let reply_message_id = payload::parse_message_id(&row.reply_message_id)?;
            let event = append_model_failed_tx(
                tx,
                thread.bot_id(),
                thread.id(),
                &turn_id,
                &trigger_message_id,
                &reply_message_id,
                &ErrorInfo::non_retryable("cancelled", "Model request cancelled"),
                created_at,
            )?;
            events.push(event);
            trigger = Some(trigger_message_id);
        }
    }
    Ok((events, trigger))
}

fn enqueue_missing_terminal_job_notifications_tx(
    tx: &Transaction<'_>,
    thread: &Thread,
    created_at: Timestamp,
) -> Result<Vec<StoredEvent>, StorageError> {
    let mut events = Vec::new();
    let jobs = query_background_jobs(
        tx,
        &BackgroundJobQuery {
            thread_id: Some(thread.id().clone()),
            notification_state: Some(NotificationState::Pending),
            ..BackgroundJobQuery::default()
        },
    )?;
    let latest_interrupt = latest_interruption_seq(tx, thread.id())?;
    for job in jobs {
        if job.status == JobStatus::Running || job.notification_id.is_none() {
            continue;
        }
        let completed_seq: Option<i64> = tx
            .query_row(
                "SELECT completed_seq FROM job_completion_meta WHERE job_id = ?1",
                params![job.job_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if job.status == JobStatus::Cancelled
            && let (Some(interrupt), Some(completed)) = (
                latest_interrupt,
                completed_seq.map(u64_from_i64).transpose()?,
            )
            && interrupt > completed
        {
            continue;
        }
        let wake = job.status != JobStatus::Cancelled;
        let restart_cancel = job.status == JobStatus::Cancelled;
        if let Some(event) =
            enqueue_notification_tx(tx, &job, job.status, wake, restart_cancel, created_at)?
        {
            events.push(event);
        }
    }
    Ok(events)
}

#[derive(Default, Clone)]
struct ThreadPreState {
    responded_incomplete: Option<(String, MessageId)>,
}

fn inspect_thread_pre_recovery(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<ThreadPreState, StorageError> {
    let mut state = ThreadPreState::default();
    for row in query_turn_rows(conn, thread_id)? {
        if row.responded_seq.is_some() && row.failed_seq.is_none() && row.checkpointed_seq.is_none()
        {
            state.responded_incomplete = Some((
                row.turn_id,
                payload::parse_message_id(&row.trigger_message_id)?,
            ));
        }
    }
    Ok(state)
}

fn turn_error_code(error_json: Option<&str>) -> Option<String> {
    let raw = error_json?;
    let value: Value = serde_json::from_str(raw).ok()?;
    value
        .get("agos_code")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn trigger_cycle_settled_for_notice(
    conn: &Connection,
    thread_id: &ThreadId,
    trigger_id: &MessageId,
    notice_id: &MessageId,
    resume_seq_i64: i64,
) -> Result<bool, StorageError> {
    // A restart notice continues its originating trigger cycle only while that
    // cycle is still unsettled. It must not revive a trigger that is already
    // terminal (including resume_exhausted) or a continuation that completed
    // or terminated after this notice was delivered.
    let mut stmt = conn.prepare(
        "SELECT trigger_message_id, failed_seq, checkpointed_seq, error_json
         FROM turns WHERE thread_id = ?1",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<i64>>(1)?,
            row.get::<_, Option<i64>>(2)?,
            row.get::<_, Option<String>>(3)?,
        ))
    })?;
    let rows = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    for (trigger, failed_seq, checkpointed_seq, error_json) in rows {
        let affects_cycle = trigger == trigger_id.as_str() || trigger == notice_id.as_str();
        if !affects_cycle {
            continue;
        }
        if trigger == trigger_id.as_str()
            && turn_error_code(error_json.as_deref()).as_deref() == Some("resume_exhausted")
        {
            return Ok(true);
        }
        if failed_seq.is_some_and(|seq| seq > resume_seq_i64)
            || checkpointed_seq.is_some_and(|seq| seq > resume_seq_i64)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn find_continuation_due_trigger(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<MessageId>, StorageError> {
    type ContinuationTurnRow = (String, String, Option<i64>, Option<i64>, Option<i64>, i64);
    let latest: Option<ContinuationTurnRow> = conn
        .query_row(
            "SELECT turn_id, trigger_message_id, responded_seq, failed_seq, checkpointed_seq,
                    MAX(
                        COALESCE(requested_seq, 0),
                        COALESCE(responded_seq, 0),
                        COALESCE(failed_seq, 0),
                        COALESCE(checkpointed_seq, 0)
                    )
             FROM turns WHERE thread_id = ?1
             ORDER BY MAX(
                 COALESCE(requested_seq, 0),
                 COALESCE(responded_seq, 0),
                 COALESCE(failed_seq, 0),
                 COALESCE(checkpointed_seq, 0)
             ) DESC, turn_id DESC
             LIMIT 1",
            params![thread_id.as_str()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    let Some((turn_id, trigger, responded, failed, checkpointed, activity_seq)) = latest else {
        return Ok(None);
    };
    if responded.is_none() || failed.is_some() || checkpointed.is_none() {
        return Ok(None);
    }
    let max_resume_seq: Option<i64> = conn
        .query_row(
            "SELECT MAX(seq) FROM turn_resumes
             WHERE thread_id = ?1 AND trigger_message_id = ?2",
            params![thread_id.as_str(), trigger.as_str()],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    if max_resume_seq.is_some_and(|resume_seq| resume_seq > activity_seq) {
        return Ok(None);
    }
    if let Some(interrupt_seq) = latest_interruption_seq(conn, thread_id)?
        && interrupt_seq >= u64::try_from(activity_seq).unwrap_or(u64::MAX)
    {
        return Ok(None);
    }
    let has_tool: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM tool_calls WHERE thread_id = ?1 AND turn_id = ?2 LIMIT 1",
            params![thread_id.as_str(), turn_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if has_tool.is_none() {
        return Ok(None);
    }
    Ok(Some(payload::parse_message_id(&trigger)?))
}

fn append_ready_checkpoints_for_thread_tx(
    tx: &Transaction<'_>,
    thread_id: &ThreadId,
    bot_id: &BotId,
    created_at: Timestamp,
    events: &mut Vec<StoredEvent>,
) -> Result<(), StorageError> {
    for row in query_turn_rows(tx, thread_id)? {
        if row.responded_seq.is_none() || row.failed_seq.is_some() || row.checkpointed_seq.is_some()
        {
            continue;
        }
        let started = query_tool_calls(
            tx,
            "WHERE thread_id = ?1 AND turn_id = ?2 AND status = 'started'",
            params![thread_id.as_str(), row.turn_id.as_str()],
        )?;
        if !started.is_empty() {
            continue;
        }
        let mapped_ids: Vec<String> = match row.message_ids_json.as_deref() {
            Some(json) => serde_json::from_str::<Vec<String>>(json)?,
            None => Vec::new(),
        };
        let consumed = consumed_ids_for_turn(tx, thread_id, &mapped_ids)?;
        let checkpoint = append_step_checkpoint_tx(
            tx,
            bot_id,
            thread_id,
            StepCheckpointInput {
                turn_id: payload::parse_turn_id(&row.turn_id)?,
                reply_message_id: payload::parse_message_id(&row.reply_message_id)?,
                consumed_message_ids: consumed,
            },
            created_at,
        )?;
        events.push(checkpoint);
    }
    Ok(())
}

fn tool_wait_target_matches(tool: &ToolCallRecord, job_id: &ToolCallId) -> bool {
    let Ok(input) = tool.input() else {
        return false;
    };
    input
        .get("job_id")
        .and_then(Value::as_str)
        .is_some_and(|value| value == job_id.as_str())
}

fn close_cross_boundary_child_jobs_tx(
    tx: &Transaction<'_>,
    affected: &HashSet<ThreadId>,
    created_at: Timestamp,
    ids: &mut dyn IdGenerator,
) -> Result<Vec<StoredEvent>, StorageError> {
    let mut events = Vec::new();
    let mut jobs = query_background_jobs(
        tx,
        &BackgroundJobQuery {
            status: Some(JobStatus::Running),
            ..BackgroundJobQuery::default()
        },
    )?;
    jobs.sort_by(|a, b| (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id)));
    for job in jobs {
        let Some(child_id) = &job.child_thread_id else {
            continue;
        };
        if !affected.contains(child_id) || affected.contains(&job.thread_id) {
            continue;
        }
        let Some(parent) = load_thread(tx, &job.thread_id)? else {
            continue;
        };
        let bot_id = parent.bot_id().clone();
        let parent_active = parent.status() == ThreadStatus::Active;
        let parent_bot_active = load_bot_status(tx, &bot_id)?.0 == "active";
        if !job.background {
            let origin = query_tool_call(tx, &job.call_id)?;
            let origin_started = origin
                .as_ref()
                .is_some_and(|tool| tool.status == ToolCallStatus::Started);
            if origin_started {
                let failed = append_event_tx(
                    tx,
                    NewEvent::new(
                        EventKind::ToolCallFailed,
                        bot_id.clone(),
                        Some(job.thread_id.clone()),
                        payload_value(&ToolCallFailedPayload {
                            call_id: job.call_id.to_string(),
                            error: ErrorPayload::from_domain(&ErrorInfo::non_retryable(
                                "cancelled",
                                "Tool call cancelled",
                            )),
                        })?,
                        created_at,
                    ),
                )?;
                events.push(failed);
            }
            let completed = append_job_completed_tx(
                tx,
                &job,
                JobStatus::Cancelled,
                None,
                None,
                Some(ErrorInfo::non_retryable("cancelled", "Job cancelled")),
                None,
                false,
                created_at,
            )?;
            events.push(completed);
            if origin_started {
                let tool = origin.expect("checked started origin");
                let result_message = tool_result_message(
                    ids.next_message_id(),
                    &job.thread_id,
                    &tool.tool_name,
                    &job.call_id,
                    "Tool call cancelled",
                    true,
                    created_at,
                );
                let message_event = append_event_tx(
                    tx,
                    NewEvent::new(
                        EventKind::MessageAppended,
                        bot_id.clone(),
                        Some(job.thread_id.clone()),
                        payload_value(&MessagePayload::from_domain(&result_message)?)?,
                        created_at,
                    ),
                )?;
                events.push(message_event);
                append_ready_checkpoints_for_thread_tx(
                    tx,
                    &job.thread_id,
                    &bot_id,
                    created_at,
                    &mut events,
                )?;
            }
            continue;
        }
        let started_tools = query_tool_calls(
            tx,
            "WHERE thread_id = ?1 AND status = 'started' AND tool_name = 'wait'
             ORDER BY rowid ASC, call_id ASC",
            params![job.thread_id.as_str()],
        )?;
        let matching: Vec<ToolCallRecord> = started_tools
            .into_iter()
            .filter(|tool| tool_wait_target_matches(tool, &job.job_id))
            .collect();
        if !matching.is_empty() {
            let completed = append_job_completed_tx(
                tx,
                &job,
                JobStatus::Cancelled,
                None,
                None,
                Some(ErrorInfo::non_retryable("cancelled", "Job cancelled")),
                None,
                true,
                created_at,
            )?;
            events.push(completed);
            let error = ErrorInfo::non_retryable("cancelled", "Job cancelled");
            for tool in matching {
                let result_message = tool_result_message(
                    ids.next_message_id(),
                    &job.thread_id,
                    &tool.tool_name,
                    &tool.call_id,
                    "Job cancelled",
                    true,
                    created_at,
                );
                let duration_ms = created_at
                    .as_unix_millis()
                    .saturating_sub(tool.started_at.as_unix_millis());
                let outcome = append_tool_completed_tx(
                    tx,
                    &bot_id,
                    &job.thread_id,
                    &tool.call_id,
                    ToolCompletionStatus::Error,
                    None,
                    Some(error.clone()),
                    duration_ms,
                    &result_message,
                    created_at,
                )?;
                events.push(outcome.0);
                events.push(outcome.1);
            }
            append_ready_checkpoints_for_thread_tx(
                tx,
                &job.thread_id,
                &bot_id,
                created_at,
                &mut events,
            )?;
            continue;
        }
        let completed = append_job_completed_tx(
            tx,
            &job,
            JobStatus::Cancelled,
            None,
            None,
            Some(ErrorInfo::non_retryable("cancelled", "Job cancelled")),
            None,
            false,
            created_at,
        )?;
        events.push(completed);
        if parent_active
            && parent_bot_active
            && let Some(updated) = query_background_job_conn(tx, &job.job_id)?
            && let Some(event) = enqueue_notification_tx(
                tx,
                &updated,
                JobStatus::Cancelled,
                true,
                false,
                created_at,
            )?
        {
            events.push(event);
        }
    }
    Ok(events)
}

fn find_unconsumed_delivered_trigger(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<MessageId>, StorageError> {
    // A delivered inbox message is an unconsumed trigger only while it is
    // wake=true and has not been settled by any of:
    // - an execution.interrupted marker at or after delivery (interrupt closes
    //   the pending execution intent before a model.requested exists);
    // - a turn row whose trigger/message_ids or checkpoint consumed list
    //   already references it (including terminal model.failed/resume_exhausted);
    // - a turn.resumed attempt recorded for this trigger (the continuation
    //   notice is tracked separately as pending/delivered work).
    let latest_interrupt = latest_interruption_seq(conn, thread_id)?;
    let steer_changed = inbox_steer_changed_ids(conn, thread_id)?;
    let mut stmt = conn.prepare(
        "SELECT id, first_seq, wake, message_json FROM messages
         WHERE thread_id = ?1 AND item_type IS NOT NULL
         ORDER BY first_seq DESC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    for (raw_id, first_seq, wake, message_json) in raw {
        let first_seq_u64 = u64_from_i64(first_seq)?;
        let message_id = payload::parse_message_id(&raw_id)?;
        if wake == 0 && !steer_changed.contains(raw_id.as_str()) {
            // wake=false notifications/hints/inputs are not schedulable active
            // work unless explicitly activated by inbox.steer control.
            continue;
        }
        if let Some(interrupt_seq) = latest_interrupt
            && first_seq_u64 <= interrupt_seq
        {
            continue;
        }
        let trigger_terminal: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM turns
                 WHERE thread_id = ?1 AND trigger_message_id = ?2
                 LIMIT 1",
                params![thread_id.as_str(), raw_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if trigger_terminal.is_some() {
            continue;
        }
        let consumed_by_request: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM turns
                 WHERE thread_id = ?1 AND message_ids_json IS NOT NULL
                   AND instr(message_ids_json, ?2) > 0
                 LIMIT 1",
                params![thread_id.as_str(), format!("\"{raw_id}\"")],
                |row| row.get(0),
            )
            .optional()?;
        let consumed_by_checkpoint: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM checkpoints
                 WHERE thread_id = ?1 AND instr(consumed_json, ?2) > 0
                 LIMIT 1",
                params![thread_id.as_str(), format!("\"{raw_id}\"")],
                |row| row.get(0),
            )
            .optional()?;
        if consumed_by_request.is_some() || consumed_by_checkpoint.is_some() {
            continue;
        }
        let resumed_this_trigger: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM turn_resumes
                 WHERE thread_id = ?1 AND trigger_message_id = ?2
                 LIMIT 1",
                params![thread_id.as_str(), raw_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if resumed_this_trigger.is_some() {
            continue;
        }
        let message = decode_message_json(&message_json)?;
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
            // A delivered restart notice continues its originating trigger
            // cycle. It is superseded once a later turn.resumed exists, and it
            // is ignored when the originating trigger/continuation is settled.
            let latest_resume: Option<(i64, String)> = conn
                .query_row(
                    "SELECT seq, trigger_message_id FROM turn_resumes
                     WHERE thread_id = ?1 ORDER BY seq DESC LIMIT 1",
                    params![thread_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            match latest_resume {
                Some((resume_seq, trigger)) if resume_seq < first_seq => {
                    let trigger_id = payload::parse_message_id(&trigger)?;
                    if trigger_cycle_settled_for_notice(
                        conn,
                        thread_id,
                        &trigger_id,
                        &message_id,
                        resume_seq,
                    )? {
                        continue;
                    }
                    return Ok(Some(trigger_id));
                }
                _ => continue,
            }
        }
        return Ok(Some(message_id));
    }
    Ok(None)
}

fn thread_has_active_work(conn: &Connection, thread_id: &ThreadId) -> Result<bool, StorageError> {
    let tools: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tool_calls WHERE thread_id = ?1 AND status = 'started'",
        params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    if tools > 0 {
        return Ok(true);
    }
    let jobs: i64 = conn.query_row(
        "SELECT COUNT(*) FROM background_jobs WHERE thread_id = ?1 AND status = 'running'",
        params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    if jobs > 0 {
        return Ok(true);
    }
    for row in query_turn_rows(conn, thread_id)? {
        if (row.requested_seq.is_some() && row.responded_seq.is_none() && row.failed_seq.is_none())
            || (row.responded_seq.is_some()
                && row.failed_seq.is_none()
                && row.checkpointed_seq.is_none())
        {
            return Ok(true);
        }
    }
    if !pending_waking_inbox_conn(conn, thread_id)?.is_empty() {
        return Ok(true);
    }
    if find_unconsumed_delivered_trigger(conn, thread_id)?.is_some() {
        return Ok(true);
    }
    Ok(false)
}

fn query_active_threads_ordered(conn: &Connection) -> Result<Vec<Thread>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT id, bot_id, title, parent_thread_id, priority, status, created_at
         FROM threads WHERE status = 'active' ORDER BY created_seq ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, i64>(6)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter().map(decode_thread_row).collect()
}

// -------------------------------------------------------------------------
// Fork transformation helpers
// -------------------------------------------------------------------------

#[derive(Default)]
struct ForkIdMap {
    messages: HashMap<String, MessageId>,
    turns: HashMap<String, TurnId>,
}

impl ForkIdMap {
    fn map_message(
        &mut self,
        source: &str,
        ids: &mut dyn IdGenerator,
    ) -> Result<MessageId, StorageError> {
        let _ = payload::parse_message_id(source)?;
        if let Some(mapped) = self.messages.get(source) {
            return Ok(mapped.clone());
        }
        let mapped = ids.next_message_id();
        self.messages.insert(source.to_owned(), mapped.clone());
        Ok(mapped)
    }

    fn map_turn(
        &mut self,
        source: &str,
        ids: &mut dyn IdGenerator,
    ) -> Result<TurnId, StorageError> {
        let _ = payload::parse_turn_id(source)?;
        if let Some(mapped) = self.turns.get(source) {
            return Ok(mapped.clone());
        }
        let mapped = ids.next_turn_id();
        self.turns.insert(source.to_owned(), mapped.clone());
        Ok(mapped)
    }
}

fn json_string_field<'a>(
    value: &'a Value,
    field: &str,
    context: &str,
) -> Result<&'a str, StorageError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| StorageError::InvalidEvent(format!("{context}.{field} must be a string")))
}

fn transform_message_value(
    value: &mut Value,
    map: &mut ForkIdMap,
    fork_thread_id: &ThreadId,
    ids: &mut dyn IdGenerator,
) -> Result<(), StorageError> {
    let object = value
        .as_object_mut()
        .ok_or_else(|| StorageError::InvalidEvent("forked message must be an object".to_owned()))?;
    let source_id = object
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| StorageError::InvalidEvent("forked message.id must be a string".to_owned()))?
        .to_owned();
    let mapped = map.map_message(&source_id, ids)?;
    let source_dedup = object
        .get("dedup_key")
        .and_then(Value::as_str)
        .map(str::to_owned);
    object.insert("id".to_owned(), Value::String(mapped.to_string()));
    object.insert(
        "thread_id".to_owned(),
        Value::String(fork_thread_id.to_string()),
    );
    if source_dedup.as_deref() == Some(source_id.as_str()) {
        object.insert("dedup_key".to_owned(), Value::String(mapped.to_string()));
    }
    Ok(())
}

fn transform_fork_payload(
    kind: EventKind,
    mut payload: Value,
    map: &mut ForkIdMap,
    fork_thread_id: &ThreadId,
    ids: &mut dyn IdGenerator,
) -> Result<Value, StorageError> {
    let context = kind.as_str();
    let map_field = |object: &mut serde_json::Map<String, Value>,
                     field: &str,
                     map: &mut ForkIdMap,
                     ids: &mut dyn IdGenerator,
                     is_turn: bool|
     -> Result<(), StorageError> {
        let source = object
            .get(field)
            .and_then(Value::as_str)
            .ok_or_else(|| {
                StorageError::InvalidEvent(format!("{context}.{field} must be a string"))
            })?
            .to_owned();
        let mapped = if is_turn {
            map.map_turn(&source, ids)?.to_string()
        } else {
            map.map_message(&source, ids)?.to_string()
        };
        object.insert(field.to_owned(), Value::String(mapped));
        Ok(())
    };
    let map_optional_field = |object: &mut serde_json::Map<String, Value>,
                              field: &str,
                              map: &mut ForkIdMap,
                              ids: &mut dyn IdGenerator|
     -> Result<(), StorageError> {
        let Some(value) = object.get(field) else {
            return Ok(());
        };
        if value.is_null() {
            return Ok(());
        }
        let source = value
            .as_str()
            .ok_or_else(|| {
                StorageError::InvalidEvent(format!("{context}.{field} must be a string or null"))
            })?
            .to_owned();
        let mapped = map.map_message(&source, ids)?.to_string();
        object.insert(field.to_owned(), Value::String(mapped));
        Ok(())
    };
    match kind {
        EventKind::InboxEnqueued => {
            let item = payload
                .get_mut("item")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| {
                    StorageError::InvalidEvent("inbox.enqueued.item must be an object".to_owned())
                })?;
            let source_id = item
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    StorageError::InvalidEvent("inbox.enqueued.item.id must be a string".to_owned())
                })?
                .to_owned();
            let source_dedup = item
                .get("dedup_key")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let mapped = map.map_message(&source_id, ids)?;
            item.insert("id".to_owned(), Value::String(mapped.to_string()));
            if source_dedup.as_deref() == Some(source_id.as_str()) {
                item.insert("dedup_key".to_owned(), Value::String(mapped.to_string()));
            }
        }
        EventKind::InboxDelivered => {
            let id = json_string_field(&payload, "inbox_id", context)?.to_owned();
            let mapped = map.map_message(&id, ids)?;
            let object = payload.as_object_mut().expect("checked object");
            object.insert("inbox_id".to_owned(), Value::String(mapped.to_string()));
            let message = payload
                .get_mut("message")
                .ok_or_else(|| StorageError::InvalidEvent("missing message".to_owned()))?;
            transform_message_value(message, map, fork_thread_id, ids)?;
        }
        EventKind::MessageAppended => {
            transform_message_value(&mut payload, map, fork_thread_id, ids)?;
        }
        EventKind::ModelRequested => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "turn_id", map, ids, true)?;
            map_field(object, "trigger_message_id", map, ids, false)?;
            map_field(object, "reply_message_id", map, ids, false)?;
            let ids_array = object
                .get("message_ids")
                .and_then(Value::as_array)
                .ok_or_else(|| StorageError::InvalidEvent("message_ids must be array".to_owned()))?
                .clone();
            let mut mapped = Vec::with_capacity(ids_array.len());
            for value in ids_array {
                let id = value.as_str().ok_or_else(|| {
                    StorageError::InvalidEvent("message_ids entries must be strings".to_owned())
                })?;
                mapped.push(Value::String(map.map_message(id, ids)?.to_string()));
            }
            object.insert("message_ids".to_owned(), Value::Array(mapped));
        }
        EventKind::ModelResponded => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "turn_id", map, ids, true)?;
            map_field(object, "reply_message_id", map, ids, false)?;
        }
        EventKind::ModelFailed => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "turn_id", map, ids, true)?;
            map_field(object, "trigger_message_id", map, ids, false)?;
            map_field(object, "reply_message_id", map, ids, false)?;
        }
        EventKind::StepCheckpointed => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "turn_id", map, ids, true)?;
            map_field(object, "reply_message_id", map, ids, false)?;
            let ids_array = object
                .get("consumed_message_ids")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    StorageError::InvalidEvent("consumed_message_ids must be array".to_owned())
                })?
                .clone();
            let mut mapped = Vec::with_capacity(ids_array.len());
            for value in ids_array {
                let id = value.as_str().ok_or_else(|| {
                    StorageError::InvalidEvent(
                        "consumed_message_ids entries must be strings".to_owned(),
                    )
                })?;
                mapped.push(Value::String(map.map_message(id, ids)?.to_string()));
            }
            object.insert("consumed_message_ids".to_owned(), Value::Array(mapped));
        }
        EventKind::TurnResumed => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "trigger_message_id", map, ids, false)?;
        }
        EventKind::ToolCallStarted => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "turn_id", map, ids, true)?;
            map_field(object, "reply_message_id", map, ids, false)?;
        }
        EventKind::JobStarted => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "turn_id", map, ids, true)?;
            map_field(object, "reply_message_id", map, ids, false)?;
            map_optional_field(object, "notification_id", map, ids)?;
        }
        EventKind::JobBackgrounded => {
            let object = payload.as_object_mut().expect("checked object");
            map_field(object, "notification_id", map, ids, false)?;
        }
        EventKind::JobWaitConsumed => {
            let object = payload.as_object_mut().expect("checked object");
            map_optional_field(object, "notification_id", map, ids)?;
        }
        _ => {}
    }
    Ok(payload)
}
