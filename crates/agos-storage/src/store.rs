//! SQLite WAL storage engine, event log, derived projections, read queries,
//! projection rebuild, and recovery snapshot APIs.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use crate::event::{EventQuery, NewEvent, StoredEvent, parse_event_kind};
use crate::migrations;
use crate::payload::{
    self, ErrorPayloadCodec, InboxItemPayloadCodec, MessagePayloadCodec, PayloadPartCodec,
};
use crate::projection::{apply_projection, u64_from_i64, u64_to_i64, validate_global_invariants};
use crate::view::*;
use agos_domain::events::{ContentBlockPayload, ErrorPayload, InboxItemPayload, MessagePayload};
use agos_domain::{
    Bot, BotId, BotStatus, CopiedFrom, DeliveryMode, ErrorInfo, EventEnvelope, FinishReason,
    JobStatus, JobType, Message, MessageId, NotificationState, Thread, ThreadId, ThreadStatus,
    Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::Value;
use std::collections::HashSet;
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

    /// Persist one durable Thread event batch in a single SQLite transaction.
    ///
    /// Storage owns its internal global `seq` only; Thread events carry no
    /// event-level sequence and ordering is stream-only. Ephemeral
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
                        copied_from_source_thread_id
                 FROM event_log WHERE seq = ?1",
                params![seq_i64],
                raw_event_row,
            )
            .optional()?;
        row.map(decode_event_row).transpose()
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

    /// Latest wake signal sequence (inbox.enqueued wake=true or delivery.changed steer).
    pub fn latest_wake_signal_seq(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<u64>, StorageError> {
        let guard = self.lock()?;
        latest_wake_signal_seq(&guard, thread_id)
    }

    // ---------------------------------------------------------------------
    // Model, history, checkpoints
    // ---------------------------------------------------------------------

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
            "SELECT messages.id, messages.message_json
             FROM thread_history JOIN messages ON messages.id = thread_history.message_id
             WHERE thread_history.thread_id = ?1
             ORDER BY thread_history.seq ASC",
        )?;
        let rows = stmt.query_map(params![thread_id.as_str()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let raw_messages = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        let mut messages = Vec::new();
        for (id, json) in raw_messages {
            let message = decode_message_json(&json)?;
            let _message_id = payload::parse_message_id(&id)?;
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
                requested: row.requested_seq.is_some(),
                responded: row.responded_seq.is_some(),
                failed: row.failed_seq.is_some(),
                failed_error,
                checkpointed: row.checkpointed_seq.is_some(),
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
        {
            let mut stmt = guard.prepare(
                "SELECT trigger_message_id, COUNT(*)
                 FROM turn_resumes WHERE thread_id = ?1 GROUP BY trigger_message_id",
            )?;
            let rows = stmt.query_map(params![thread_id.as_str()], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (trigger, count) = row?;
                let trigger = payload::parse_message_id(&trigger)?;
                resume_counts.insert(
                    trigger,
                    u32::try_from(count).map_err(|_| {
                        StorageError::InvalidEvent("resume count overflow".to_owned())
                    })?,
                );
            }
        }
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
            .map(|event| -> Result<EventEnvelope, StorageError> {
                Ok(EventEnvelope {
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
            pending_inbox,
            tool_calls,
            jobs,
            turns,
            checkpoints,
            resume_counts,
            terminal_error,
            interrupted_suspended,
            steer_changed_inbox_ids,
        })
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
             DELETE FROM job_wait_consumed;
             DELETE FROM fork_state;
             DELETE FROM fork_records;
             DELETE FROM threads;
             DELETE FROM bots;",
        )?;

        let raw_events = {
            let mut stmt = tx.prepare(
                "SELECT seq, kind, bot_id, thread_id, payload, created_at,
                        copied_from_source_thread_id
                 FROM event_log ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map([], raw_event_row)?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let mut replayed = 0_u64;
        for raw in raw_events {
            let (seq, kind, bot_id, thread_id, payload, created_at, copied_source_thread) = raw;
            let seq_u64 = u64_from_i64(seq)?;
            let kind = parse_event_kind(&kind)?;
            let bot_id = payload::parse_bot_id(&bot_id)?;
            let thread_id = thread_id
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?;
            let payload: Value = serde_json::from_str(&payload)?;
            let created_at = Timestamp::from_unix_millis(u64_from_i64(created_at)?);
            let copied_from = copied_source_thread
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?
                .map(|source_thread_id| CopiedFrom { source_thread_id });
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

type RawEventRow = (
    i64,
    String,
    String,
    Option<String>,
    String,
    i64,
    Option<String>,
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
    ))
}

fn decode_event_row(raw: RawEventRow) -> Result<StoredEvent, StorageError> {
    let (seq, kind, bot_id, thread_id, payload, created_at, copied_thread) = raw;
    let payload: Value = serde_json::from_str(&payload)?;
    let copied_from = copied_thread
        .as_deref()
        .map(payload::parse_thread_id)
        .transpose()?
        .map(|source_thread_id| CopiedFrom { source_thread_id });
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
                copied_from_source_thread_id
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
    let copied_thread = event
        .copied_from
        .as_ref()
        .map(|copied| copied.source_thread_id.as_str().to_owned());
    tx.execute(
        "INSERT INTO event_log
         (seq, kind, bot_id, thread_id, payload, created_at,
          copied_from_source_thread_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            next_seq,
            event.kind.as_str(),
            event.bot_id.as_str(),
            event.thread_id.as_ref().map(ThreadId::as_str),
            payload_json,
            created_at,
            copied_thread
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
