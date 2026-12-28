//! SQLite WAL storage engine, event log, and derived projections.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use crate::event::{EventEnvelope, EventKind, EventQuery, NewEvent};
use crate::migrations;
use crate::payload::{
    self, BotCreatedPayload, ContentBlockPayload, InboxConsumedPayload, MessagePayload,
    ModelFailedErrorPayload, ModelFailedPayload, ModelRequestPayload, ModelResponsePayload,
    ParsedPayload, StepCheckpointPayload, ThreadCreatedPayload, effective_dedup_key,
};
use crate::view::{
    CommitStepOutcome, EnqueueOutcome, InboxEntry, ModelFailedRecord, ModelRequestEntry,
    ModelRequestRecord, ModelResponseEntry, ModelTraceEntry, RebuildReport, StepCheckpoint,
    StepCommit, StoragePragmas,
};
use agos_domain::{
    Bot, BotId, ContentBlock, FinishReason, Message, MessageId, Thread, ThreadId, Timestamp, TurnId,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::Value;
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

/// Single-writer SQLite storage for the global event log and derived views.
#[derive(Debug)]
pub struct Storage {
    conn: Mutex<Connection>,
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
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, StorageError> {
        self.conn.lock().map_err(|_| StorageError::LockPoisoned)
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
        let seq: i64 =
            guard.query_row("SELECT COALESCE(MAX(seq), 0) FROM event_log", [], |row| {
                row.get(0)
            })?;
        u64_from_i64(seq)
    }

    /// Append one validated event and atomically apply its projection.
    pub fn append_event(&self, event: NewEvent) -> Result<EventEnvelope, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let envelope = append_event_tx(&tx, event)?;
        tx.commit()?;
        Ok(envelope)
    }

    /// Read committed events matching `query` in ascending global `seq` order.
    pub fn read_events(&self, query: &EventQuery) -> Result<Vec<EventEnvelope>, StorageError> {
        let guard = self.lock()?;
        read_events_with_conn(&guard, query)
    }

    /// Read one committed event by global `seq`.
    pub fn get_event(&self, seq: u64) -> Result<Option<EventEnvelope>, StorageError> {
        let seq_i64 = u64_to_i64(seq)?;
        let guard = self.lock()?;
        let row = guard
            .query_row(
                "SELECT seq, kind, bot_id, thread_id, payload, created_at
                 FROM event_log WHERE seq = ?1",
                params![seq_i64],
                raw_event_row,
            )
            .optional()?;
        row.map(decode_event_row).transpose()
    }

    /// Append `bot.created` for a caller-constructed Bot.
    pub fn create_bot(&self, bot: &Bot) -> Result<EventEnvelope, StorageError> {
        // TODO(M3): atomically create the Bot's unique maintainer Thread with bot
        // creation per docs/architecture/threads.md maintainer rules and roadmap M3;
        // M1 only records bot.created.
        let payload = payload_value(&BotCreatedPayload {
            name: bot.name().map(str::to_owned),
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
        let row = guard
            .query_row(
                "SELECT id, name, created_at FROM bots WHERE id = ?1",
                params![bot_id.as_str()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        row.map(|(id, name, created_at)| {
            let id = BotId::parse(id)
                .map_err(|error| StorageError::InvalidEvent(format!("invalid bot id: {error}")))?;
            Ok(Bot::new(
                id,
                name,
                Timestamp::from_unix_millis(u64_from_i64(created_at)?),
            ))
        })
        .transpose()
    }

    /// List all Bots in creation order.
    pub fn list_bots(&self) -> Result<Vec<Bot>, StorageError> {
        let guard = self.lock()?;
        let mut stmt =
            guard.prepare("SELECT id, name, created_at FROM bots ORDER BY created_seq ASC")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        let raw = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        raw.into_iter()
            .map(|(id, name, created_at)| {
                let id = BotId::parse(id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid bot id: {error}"))
                })?;
                Ok(Bot::new(
                    id,
                    name,
                    Timestamp::from_unix_millis(u64_from_i64(created_at)?),
                ))
            })
            .collect()
    }

    /// Append `thread.created` for a caller-constructed Thread.
    pub fn create_thread(&self, thread: &Thread) -> Result<EventEnvelope, StorageError> {
        let payload = payload_value(&ThreadCreatedPayload {
            title: thread.title().map(str::to_owned),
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
        let guard = self.lock()?;
        load_thread(&guard, thread_id)
    }

    /// List Threads owned by `bot_id` in creation order.
    pub fn list_threads(&self, bot_id: &BotId) -> Result<Vec<Thread>, StorageError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
            "SELECT id, bot_id, title, created_at FROM threads
             WHERE bot_id = ?1 ORDER BY created_seq ASC",
        )?;
        let rows = stmt.query_map(params![bot_id.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?;
        let raw = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        raw.into_iter().map(decode_thread_row).collect()
    }

    /// Enqueue a Message into its Thread's durable inbox with `(thread_id, dedup_key)` dedup.
    pub fn enqueue_message(&self, message: &Message) -> Result<EnqueueOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let thread_id = message.thread_id().clone();
        let bot_id = thread_owner(&tx, &thread_id)?;
        let dedup_key = effective_dedup_key(message);
        let existing_id: Option<String> = tx
            .query_row(
                "SELECT message_id FROM inbox WHERE thread_id = ?1 AND dedup_key = ?2",
                params![thread_id.as_str(), dedup_key],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(existing_id) = existing_id {
            let message = load_message_by_id(&tx, &existing_id)?.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "inbox references missing message {existing_id}"
                ))
            })?;
            tx.commit()?;
            return Ok(EnqueueOutcome {
                message,
                deduplicated: true,
                event: None,
            });
        }

        let payload = payload_value(&MessagePayload::from_domain(message)?)?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::MessageEnqueued,
                bot_id,
                Some(thread_id),
                payload,
                message.created_at(),
            ),
        )?;
        tx.commit()?;
        Ok(EnqueueOutcome {
            message: message.clone(),
            deduplicated: false,
            event: Some(event),
        })
    }

    /// Append `message.appended` to a Thread's canonical history.
    pub fn append_message(&self, message: &Message) -> Result<EventEnvelope, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bot_id = thread_owner(&tx, message.thread_id())?;
        let payload = payload_value(&MessagePayload::from_domain(message)?)?;
        let event = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::MessageAppended,
                bot_id,
                Some(message.thread_id().clone()),
                payload,
                message.created_at(),
            ),
        )?;
        tx.commit()?;
        Ok(event)
    }

    /// Append `model.requested` for a Thread wake turn.
    pub fn record_model_request(
        &self,
        record: ModelRequestRecord,
    ) -> Result<EventEnvelope, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bot_id = thread_owner(&tx, &record.thread_id)?;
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
        tx.commit()?;
        Ok(event)
    }

    /// Append `model.failed` for a failed model call without consuming inbox or
    /// committing a reply or Step checkpoint.
    pub fn record_model_failed(
        &self,
        record: ModelFailedRecord,
    ) -> Result<EventEnvelope, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bot_id = thread_owner(&tx, &record.thread_id)?;
        let payload = payload_value(&ModelFailedPayload {
            turn_id: record.turn_id.to_string(),
            trigger_message_id: record.trigger_message_id.to_string(),
            reply_message_id: record.reply_message_id.to_string(),
            error: ModelFailedErrorPayload {
                agos_code: record.error.agos_code,
                message: record.error.message,
                retryable: record.error.retryable,
            },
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
        tx.commit()?;
        Ok(event)
    }

    /// Atomically commit one completed Step in a single transaction.
    pub fn commit_step(&self, commit: StepCommit) -> Result<CommitStepOutcome, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if commit.reply.thread_id() != &commit.thread_id {
            return Err(StorageError::InvalidEvent(format!(
                "reply message belongs to thread {}, expected {}",
                commit.reply.thread_id(),
                commit.thread_id
            )));
        }
        let bot_id = thread_owner(&tx, &commit.thread_id)?;
        let created_at = commit.created_at;

        let mut appended_messages = Vec::new();
        let mut seen_consumed = HashSet::new();
        for message_id in &commit.consumed_message_ids {
            if !seen_consumed.insert(message_id.clone()) {
                return Err(StorageError::InvalidEvent(format!(
                    "duplicate consumed message id {message_id}"
                )));
            }
            let row: Option<(i64, String)> = tx
                .query_row(
                    "SELECT inbox.consumed, messages.message_json
                     FROM inbox JOIN messages ON messages.id = inbox.message_id
                     WHERE inbox.thread_id = ?1 AND inbox.message_id = ?2",
                    params![commit.thread_id.as_str(), message_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (consumed, message_json) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "message {message_id} is not in thread {} inbox",
                    commit.thread_id
                ))
            })?;
            if consumed != 0 {
                return Err(StorageError::Conflict(format!(
                    "message {message_id} is already consumed"
                )));
            }
            let already_appended: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM thread_history WHERE thread_id = ?1 AND message_id = ?2",
                    params![commit.thread_id.as_str(), message_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if already_appended.is_none() {
                let message = decode_message_json(&message_json)?;
                let payload = payload_value(&MessagePayload::from_domain(&message)?)?;
                let event = append_event_tx(
                    &tx,
                    NewEvent::new(
                        EventKind::MessageAppended,
                        bot_id.clone(),
                        Some(commit.thread_id.clone()),
                        payload,
                        created_at,
                    ),
                )?;
                appended_messages.push(event);
            }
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
            usage: commit.usage,
        })?;
        let model_responded = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::ModelResponded,
                bot_id.clone(),
                Some(commit.thread_id.clone()),
                response_payload,
                created_at,
            ),
        )?;

        let reply_payload = payload_value(&MessagePayload::from_domain(&commit.reply)?)?;
        let reply_appended = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::MessageAppended,
                bot_id.clone(),
                Some(commit.thread_id.clone()),
                reply_payload,
                created_at,
            ),
        )?;

        let inbox_consumed = if commit.consumed_message_ids.is_empty() {
            None
        } else {
            let consumed_payload = payload_value(&InboxConsumedPayload {
                message_ids: commit
                    .consumed_message_ids
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
            })?;
            Some(append_event_tx(
                &tx,
                NewEvent::new(
                    EventKind::InboxConsumed,
                    bot_id.clone(),
                    Some(commit.thread_id.clone()),
                    consumed_payload,
                    created_at,
                ),
            )?)
        };

        let checkpoint_payload = payload_value(&StepCheckpointPayload {
            turn_id: commit.turn_id.to_string(),
            reply_message_id: commit.reply.id().to_string(),
            consumed_message_ids: commit
                .consumed_message_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
        })?;
        let step_checkpointed = append_event_tx(
            &tx,
            NewEvent::new(
                EventKind::StepCheckpointed,
                bot_id,
                Some(commit.thread_id),
                checkpoint_payload,
                created_at,
            ),
        )?;

        tx.commit()?;
        Ok(CommitStepOutcome {
            appended_messages,
            model_responded,
            reply_appended,
            inbox_consumed,
            step_checkpointed,
        })
    }

    /// Load the canonical Thread history messages in append order.
    pub fn thread_history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, StorageError> {
        let guard = self.lock()?;
        let mut stmt = guard.prepare(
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

    /// Load one Message payload by identifier.
    pub fn get_message(&self, message_id: &MessageId) -> Result<Option<Message>, StorageError> {
        let guard = self.lock()?;
        load_message_by_id(&guard, message_id.as_str())
    }

    /// Read all inbox entries for `thread_id`, pending and consumed, in enqueue order.
    pub fn inbox(&self, thread_id: &ThreadId) -> Result<Vec<InboxEntry>, StorageError> {
        let guard = self.lock()?;
        query_inbox(&guard, thread_id, false)
    }

    /// Read pending (unconsumed) inbox entries for `thread_id` in enqueue order.
    pub fn inbox_pending(&self, thread_id: &ThreadId) -> Result<Vec<InboxEntry>, StorageError> {
        let guard = self.lock()?;
        query_inbox(&guard, thread_id, true)
    }

    /// Read ordered model request/response trace entries for `thread_id`.
    pub fn model_trace(&self, thread_id: &ThreadId) -> Result<Vec<ModelTraceEntry>, StorageError> {
        let guard = self.lock()?;
        let mut entries = Vec::new();

        let mut req_stmt = guard.prepare(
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
                turn_id: parse_turn_id(&turn_id)?,
                trigger_message_id: parse_message_id(&trigger_message_id)?,
                reply_message_id: parse_message_id(&reply_message_id)?,
                message_ids: parse_message_id_list_json(&message_ids_json)?,
                created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
            }));
        }

        let mut resp_stmt = guard.prepare(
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
            let content_payload: Vec<ContentBlockPayload> = serde_json::from_str(&content_json)
                .map_err(|error| {
                    StorageError::InvalidEvent(format!(
                        "invalid stored model response content: {error}"
                    ))
                })?;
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
                turn_id: parse_turn_id(&turn_id)?,
                reply_message_id: MessageId::parse(&reply_message_id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid reply_message_id: {error}"))
                })?,
                content,
                finish_reason,
                usage,
                created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
            }));
        }

        entries.sort_by_key(ModelTraceEntry::seq);
        Ok(entries)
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

    /// Clear all derived views and replay the event log to rebuild them.
    pub fn rebuild_projections(&self) -> Result<RebuildReport, StorageError> {
        let mut guard = self.lock()?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "DELETE FROM checkpoints;
             DELETE FROM model_responses;
             DELETE FROM model_requests;
             DELETE FROM thread_history;
             DELETE FROM inbox;
             DELETE FROM messages;
             DELETE FROM threads;
             DELETE FROM bots;",
        )?;

        let raw_events = {
            let mut stmt = tx.prepare(
                "SELECT seq, kind, bot_id, thread_id, payload, created_at
                 FROM event_log ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map([], raw_event_row)?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let mut replayed = 0_u64;
        for raw in raw_events {
            let (seq, kind, bot_id, thread_id, payload, created_at) = raw;
            let seq_u64 = u64_from_i64(seq)?;
            let kind = EventKind::parse(&kind)?;
            let bot_id = payload::parse_bot_id(&bot_id)?;
            let thread_id = thread_id
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?;
            let payload: Value = serde_json::from_str(&payload)?;
            let created_at = Timestamp::from_unix_millis(u64_from_i64(created_at)?);
            let parsed = payload::parse_event_payload(kind, &payload)?;
            apply_projection(
                &tx,
                seq_u64,
                &bot_id,
                thread_id.as_ref(),
                parsed,
                created_at,
            )?;
            replayed += 1;
        }
        tx.commit()?;
        Ok(RebuildReport {
            events_replayed: replayed,
        })
    }

    #[cfg(test)]
    fn execute_for_test(&self, sql: &str) -> Result<(), StorageError> {
        let guard = self.lock()?;
        guard.execute_batch(sql)?;
        Ok(())
    }
}

type RawEventRow = (i64, String, String, Option<String>, String, i64);

fn raw_event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawEventRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}

fn decode_event_row(raw: RawEventRow) -> Result<EventEnvelope, StorageError> {
    let (seq, kind, bot_id, thread_id, payload, created_at) = raw;
    let payload: Value = serde_json::from_str(&payload)?;
    Ok(EventEnvelope {
        seq: u64_from_i64(seq)?,
        kind: EventKind::parse(&kind)?,
        bot_id: payload::parse_bot_id(&bot_id)?,
        thread_id: thread_id
            .as_deref()
            .map(payload::parse_thread_id)
            .transpose()?,
        payload,
        created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
    })
}

fn read_events_with_conn(
    conn: &Connection,
    query: &EventQuery,
) -> Result<Vec<EventEnvelope>, StorageError> {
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
        "SELECT seq, kind, bot_id, thread_id, payload, created_at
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

fn append_event_tx(tx: &Transaction<'_>, event: NewEvent) -> Result<EventEnvelope, StorageError> {
    let parsed = payload::parse_event_payload(event.kind, &event.payload)?;
    let next_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM event_log",
        [],
        |row| row.get(0),
    )?;
    let seq = u64_from_i64(next_seq)?;
    let created_at = ts_to_i64(event.created_at)?;
    let payload_json = serde_json::to_string(&event.payload)?;
    tx.execute(
        "INSERT INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            next_seq,
            event.kind.as_str(),
            event.bot_id.as_str(),
            event.thread_id.as_ref().map(|id| id.as_str()),
            payload_json,
            created_at
        ],
    )?;
    apply_projection(
        tx,
        seq,
        &event.bot_id,
        event.thread_id.as_ref(),
        parsed,
        event.created_at,
    )?;
    Ok(EventEnvelope {
        seq,
        kind: event.kind,
        bot_id: event.bot_id,
        thread_id: event.thread_id,
        payload: event.payload,
        created_at: event.created_at,
    })
}

fn apply_projection(
    conn: &Connection,
    seq: u64,
    bot_id: &BotId,
    thread_id: Option<&ThreadId>,
    parsed: ParsedPayload,
    created_at: Timestamp,
) -> Result<(), StorageError> {
    let seq_i64 = u64_to_i64(seq)?;
    let created_i64 = ts_to_i64(created_at)?;
    match parsed {
        ParsedPayload::BotCreated(payload) => {
            if thread_id.is_some() {
                return Err(StorageError::InvalidEvent(
                    "bot.created must not carry a thread_id".to_owned(),
                ));
            }
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM bots WHERE id = ?1",
                    params![bot_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "bot {} already exists",
                    bot_id
                )));
            }
            conn.execute(
                "INSERT INTO bots (id, name, created_at, created_seq)
                 VALUES (?1, ?2, ?3, ?4)",
                params![bot_id.as_str(), payload.name, created_i64, seq_i64],
            )?;
        }
        ParsedPayload::ThreadCreated(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::ThreadCreated)?;
            ensure_bot_exists(conn, bot_id)?;
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM threads WHERE id = ?1",
                    params![thread_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already exists"
                )));
            }
            conn.execute(
                "INSERT INTO threads (id, bot_id, title, created_at, created_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    thread_id.as_str(),
                    bot_id.as_str(),
                    payload.title,
                    created_i64,
                    seq_i64
                ],
            )?;
        }
        ParsedPayload::MessageEnqueued(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::MessageEnqueued)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let message = payload.into_domain()?;
            if message.thread_id() != thread_id {
                return Err(StorageError::InvalidEvent(format!(
                    "message thread {} does not match event thread {thread_id}",
                    message.thread_id()
                )));
            }
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM messages WHERE id = ?1",
                    params![message.id().as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "message {} already exists",
                    message.id()
                )));
            }
            let dedup_key = effective_dedup_key(&message);
            let duplicate_dedup: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM inbox WHERE thread_id = ?1 AND dedup_key = ?2",
                    params![thread_id.as_str(), dedup_key],
                    |row| row.get(0),
                )
                .optional()?;
            if duplicate_dedup.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already has dedup key {dedup_key}"
                )));
            }
            let message_json = serde_json::to_string(&MessagePayload::from_domain(&message)?)?;
            conn.execute(
                "INSERT INTO messages
                 (id, thread_id, message_json, wake, dedup_key, created_at, first_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    message.id().as_str(),
                    thread_id.as_str(),
                    message_json,
                    i64::from(message.wake()),
                    dedup_key,
                    created_i64,
                    seq_i64
                ],
            )?;
            conn.execute(
                "INSERT INTO inbox
                 (thread_id, enqueue_seq, message_id, dedup_key, consumed, consumed_seq)
                 VALUES (?1, ?2, ?3, ?4, 0, NULL)",
                params![
                    thread_id.as_str(),
                    seq_i64,
                    message.id().as_str(),
                    dedup_key
                ],
            )?;
        }
        ParsedPayload::ModelRequested(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::ModelRequested)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let (turn_id, trigger_message_id, reply_message_id, message_ids) = payload.parse()?;
            if message_ids.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "model.requested requires at least one message id".to_owned(),
                ));
            }
            if !message_ids.contains(&trigger_message_id) {
                return Err(StorageError::InvalidEvent(format!(
                    "model.requested trigger message {trigger_message_id} is not included in message_ids"
                )));
            }
            let owner_thread: Option<String> = conn
                .query_row(
                    "SELECT thread_id FROM messages WHERE id = ?1",
                    params![trigger_message_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            match owner_thread {
                Some(owner) if owner == thread_id.as_str() => {}
                Some(owner) => {
                    return Err(StorageError::InvalidEvent(format!(
                        "request trigger message {trigger_message_id} belongs to thread {owner}, not {thread_id}"
                    )));
                }
                None => {
                    return Err(StorageError::InvalidEvent(format!(
                        "request trigger message {trigger_message_id} does not exist"
                    )));
                }
            }
            for message_id in &message_ids {
                let owner_thread: Option<String> = conn
                    .query_row(
                        "SELECT thread_id FROM messages WHERE id = ?1",
                        params![message_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                match owner_thread {
                    Some(owner) if owner == thread_id.as_str() => {}
                    Some(owner) => {
                        return Err(StorageError::InvalidEvent(format!(
                            "request message {message_id} belongs to thread {owner}, not {thread_id}"
                        )));
                    }
                    None => {
                        return Err(StorageError::InvalidEvent(format!(
                            "request message {message_id} does not exist"
                        )));
                    }
                }
            }
            let message_ids_json = serde_json::to_string(&payload.message_ids)?;
            conn.execute(
                "INSERT INTO model_requests
                 (seq, bot_id, thread_id, turn_id, trigger_message_id, reply_message_id,
                  message_ids_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    turn_id.as_str(),
                    trigger_message_id.as_str(),
                    reply_message_id.as_str(),
                    message_ids_json,
                    created_i64
                ],
            )?;
        }
        ParsedPayload::ModelResponded(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::ModelResponded)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let turn_id = parse_turn_id(&payload.turn_id)?;
            let reply_message_id =
                MessageId::parse(&payload.reply_message_id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid reply_message_id: {error}"))
                })?;
            let _content = payload
                .content
                .iter()
                .cloned()
                .map(ContentBlockPayload::into_domain)
                .collect::<Result<Vec<ContentBlock>, _>>()?;
            let content_json = serde_json::to_string(&payload.content)?;
            let usage_json = payload
                .usage
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            conn.execute(
                "INSERT INTO model_responses
                 (seq, bot_id, thread_id, turn_id, reply_message_id, content_json,
                  finish_reason, usage_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    turn_id.as_str(),
                    reply_message_id.as_str(),
                    content_json,
                    payload.finish_reason.as_str(),
                    usage_json,
                    created_i64
                ],
            )?;
        }
        ParsedPayload::ModelFailed(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::ModelFailed)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let (_, trigger_message_id, _) = payload.parse()?;
            let owner_thread: Option<String> = conn
                .query_row(
                    "SELECT thread_id FROM messages WHERE id = ?1",
                    params![trigger_message_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            match owner_thread {
                Some(owner) if owner == thread_id.as_str() => {}
                Some(owner) => {
                    return Err(StorageError::InvalidEvent(format!(
                        "failed trigger message {trigger_message_id} belongs to thread {owner}, not {thread_id}"
                    )));
                }
                None => {
                    return Err(StorageError::InvalidEvent(format!(
                        "failed trigger message {trigger_message_id} does not exist"
                    )));
                }
            }
        }
        ParsedPayload::MessageAppended(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::MessageAppended)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let message = payload.into_domain()?;
            if message.thread_id() != thread_id {
                return Err(StorageError::InvalidEvent(format!(
                    "message thread {} does not match event thread {thread_id}",
                    message.thread_id()
                )));
            }
            let in_history: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM thread_history WHERE message_id = ?1",
                    params![message.id().as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if in_history.is_some() {
                return Err(StorageError::Conflict(format!(
                    "message {} is already appended to history",
                    message.id()
                )));
            }
            ensure_message_row(conn, &message, seq_i64, created_i64)?;
            conn.execute(
                "INSERT INTO thread_history (thread_id, seq, message_id)
                 VALUES (?1, ?2, ?3)",
                params![thread_id.as_str(), seq_i64, message.id().as_str()],
            )?;
        }
        ParsedPayload::InboxConsumed(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::InboxConsumed)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let message_ids = payload.parse_ids()?;
            if message_ids.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "inbox.consumed requires at least one message id".to_owned(),
                ));
            }
            let mut seen = HashSet::new();
            for message_id in &message_ids {
                if !seen.insert(message_id.clone()) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate message id {message_id} in inbox.consumed"
                    )));
                }
                let consumed: Option<i64> = conn
                    .query_row(
                        "SELECT consumed FROM inbox
                         WHERE thread_id = ?1 AND message_id = ?2",
                        params![thread_id.as_str(), message_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                match consumed {
                    Some(0) => {}
                    Some(_) => {
                        return Err(StorageError::Conflict(format!(
                            "message {message_id} is already consumed"
                        )));
                    }
                    None => {
                        return Err(StorageError::InvalidEvent(format!(
                            "message {message_id} is not in thread {thread_id} inbox"
                        )));
                    }
                }
            }
            for message_id in &message_ids {
                conn.execute(
                    "UPDATE inbox SET consumed = 1, consumed_seq = ?1
                     WHERE thread_id = ?2 AND message_id = ?3",
                    params![seq_i64, thread_id.as_str(), message_id.as_str()],
                )?;
            }
        }
        ParsedPayload::StepCheckpointed(payload) => {
            let thread_id = require_thread_id(thread_id, EventKind::StepCheckpointed)?;
            ensure_thread_owner(conn, thread_id, bot_id)?;
            let (turn_id, reply_message_id, consumed_message_ids) = payload.parse()?;
            let mut seen = HashSet::new();
            for message_id in &consumed_message_ids {
                if !seen.insert(message_id.clone()) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate message id {message_id} in step.checkpointed"
                    )));
                }
            }
            let reply_in_history: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM thread_history
                     WHERE thread_id = ?1 AND message_id = ?2",
                    params![thread_id.as_str(), reply_message_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if reply_in_history.is_none() {
                return Err(StorageError::InvalidEvent(format!(
                    "checkpoint reply message {reply_message_id} is not in thread {thread_id} history"
                )));
            }
            for message_id in &consumed_message_ids {
                let consumed: Option<i64> = conn
                    .query_row(
                        "SELECT consumed FROM inbox
                         WHERE thread_id = ?1 AND message_id = ?2",
                        params![thread_id.as_str(), message_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                if consumed != Some(1) {
                    return Err(StorageError::InvalidEvent(format!(
                        "checkpoint consumed message {message_id} is not consumed in thread {thread_id}"
                    )));
                }
            }
            let consumed_json = serde_json::to_string(&payload.consumed_message_ids)?;
            conn.execute(
                "INSERT INTO checkpoints
                 (seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    turn_id.as_str(),
                    reply_message_id.as_str(),
                    consumed_json,
                    created_i64
                ],
            )?;
        }
    }
    Ok(())
}

fn ensure_bot_exists(conn: &Connection, bot_id: &BotId) -> Result<(), StorageError> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM bots WHERE id = ?1",
            params![bot_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if exists.is_none() {
        return Err(StorageError::NotFound {
            entity: "bot",
            id: bot_id.to_string(),
        });
    }
    Ok(())
}

fn thread_owner(conn: &Connection, thread_id: &ThreadId) -> Result<BotId, StorageError> {
    let bot_id: Option<String> = conn
        .query_row(
            "SELECT bot_id FROM threads WHERE id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let bot_id = bot_id.ok_or_else(|| StorageError::NotFound {
        entity: "thread",
        id: thread_id.to_string(),
    })?;
    payload::parse_bot_id(&bot_id)
}

fn ensure_thread_owner(
    conn: &Connection,
    thread_id: &ThreadId,
    bot_id: &BotId,
) -> Result<(), StorageError> {
    let owner = thread_owner(conn, thread_id)?;
    if &owner != bot_id {
        return Err(StorageError::InvalidEvent(format!(
            "event bot {bot_id} does not own thread {thread_id}"
        )));
    }
    Ok(())
}

fn require_thread_id(
    thread_id: Option<&ThreadId>,
    kind: EventKind,
) -> Result<&ThreadId, StorageError> {
    thread_id.ok_or_else(|| {
        StorageError::InvalidEvent(format!("{} requires a thread_id", kind.as_str()))
    })
}

fn ensure_message_row(
    conn: &Connection,
    message: &Message,
    seq: i64,
    created_at: i64,
) -> Result<(), StorageError> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT message_json FROM messages WHERE id = ?1",
            params![message.id().as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let payload = MessagePayload::from_domain(message)?;
    let message_json = serde_json::to_string(&payload)?;
    if let Some(existing) = existing {
        let existing_message = decode_message_json(&existing)?;
        if existing_message != *message {
            return Err(StorageError::Conflict(format!(
                "message {} already exists with different content",
                message.id()
            )));
        }
        return Ok(());
    }
    conn.execute(
        "INSERT INTO messages
         (id, thread_id, message_json, wake, dedup_key, created_at, first_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            message.id().as_str(),
            message.thread_id().as_str(),
            message_json,
            i64::from(message.wake()),
            effective_dedup_key(message),
            created_at,
            seq
        ],
    )?;
    Ok(())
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

fn decode_thread_row(row: (String, String, Option<String>, i64)) -> Result<Thread, StorageError> {
    let (id, bot_id, title, created_at) = row;
    let id = payload::parse_thread_id(&id)?;
    let bot_id = payload::parse_bot_id(&bot_id)?;
    Ok(Thread::new(
        id,
        bot_id,
        title,
        Timestamp::from_unix_millis(u64_from_i64(created_at)?),
    ))
}

fn load_thread(conn: &Connection, thread_id: &ThreadId) -> Result<Option<Thread>, StorageError> {
    let row = conn
        .query_row(
            "SELECT id, bot_id, title, created_at FROM threads WHERE id = ?1",
            params![thread_id.as_str()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()?;
    row.map(decode_thread_row).transpose()
}

fn query_inbox(
    conn: &Connection,
    thread_id: &ThreadId,
    pending_only: bool,
) -> Result<Vec<InboxEntry>, StorageError> {
    let sql = if pending_only {
        "SELECT i.enqueue_seq, t.bot_id, m.message_json, i.consumed, i.consumed_seq
         FROM inbox i
         JOIN messages m ON m.id = i.message_id
         JOIN threads t ON t.id = i.thread_id
         WHERE i.thread_id = ?1 AND i.consumed = 0
         ORDER BY i.enqueue_seq ASC"
    } else {
        "SELECT i.enqueue_seq, t.bot_id, m.message_json, i.consumed, i.consumed_seq
         FROM inbox i
         JOIN messages m ON m.id = i.message_id
         JOIN threads t ON t.id = i.thread_id
         WHERE i.thread_id = ?1
         ORDER BY i.enqueue_seq ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<i64>>(4)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    raw.into_iter()
        .map(
            |(enqueue_seq, bot_id, message_json, consumed, consumed_seq)| {
                Ok(InboxEntry {
                    enqueue_seq: u64_from_i64(enqueue_seq)?,
                    bot_id: payload::parse_bot_id(&bot_id)?,
                    message: decode_message_json(&message_json)?,
                    consumed: consumed != 0,
                    consumed_seq: consumed_seq.map(u64_from_i64).transpose()?,
                })
            },
        )
        .collect()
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
                    turn_id: parse_turn_id(&turn_id)?,
                    reply_message_id: MessageId::parse(&reply_message_id).map_err(|error| {
                        StorageError::InvalidEvent(format!("invalid reply_message_id: {error}"))
                    })?,
                    consumed_message_ids: parse_message_id_list_json(&consumed_json)?,
                    created_at: Timestamp::from_unix_millis(u64_from_i64(created_at)?),
                })
            },
        )
        .collect()
}

fn parse_turn_id(value: &str) -> Result<TurnId, StorageError> {
    TurnId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid turn_id: {error}")))
}

fn parse_message_id(value: &str) -> Result<MessageId, StorageError> {
    MessageId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid message_id: {error}")))
}

fn parse_message_id_list_json(value: &str) -> Result<Vec<MessageId>, StorageError> {
    let ids: Vec<String> = serde_json::from_str(value)?;
    ids.into_iter()
        .map(|id| {
            MessageId::parse(&id)
                .map_err(|error| StorageError::InvalidEvent(format!("invalid message_id: {error}")))
        })
        .collect()
}

fn payload_value<T: serde::Serialize>(value: &T) -> Result<Value, StorageError> {
    Ok(serde_json::to_value(value)?)
}

fn u64_to_i64(value: u64) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|_| StorageError::InvalidArgument(format!("value {value} exceeds SQLite integer")))
}

fn u64_from_i64(value: i64) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| {
        StorageError::InvalidEvent(format!(
            "negative SQLite integer {value} where u64 expected"
        ))
    })
}

fn ts_to_i64(timestamp: Timestamp) -> Result<i64, StorageError> {
    i64::try_from(timestamp.as_unix_millis())
        .map_err(|_| StorageError::TimestampOutOfRange(timestamp.as_unix_millis()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view::StepCommit;
    use agos_domain::{Bot, MessageSource, Provenance, Thread};
    use serde_json::json;

    fn bot_id(n: u16) -> BotId {
        BotId::parse(format!("bot_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid bot id")
    }

    fn thread_id(n: u16) -> ThreadId {
        ThreadId::parse(format!("thr_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid thread id")
    }

    fn message_id(n: u16) -> MessageId {
        MessageId::parse(format!("msg_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid message id")
    }

    fn turn_id(n: u16) -> TurnId {
        TurnId::parse(format!("turn_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid turn id")
    }

    fn ts(millis: u64) -> Timestamp {
        Timestamp::from_unix_millis(millis)
    }

    fn message(
        id: u16,
        thread: &ThreadId,
        text: &str,
        dedup_key: &str,
        created_at: u64,
    ) -> Message {
        Message::new(
            message_id(id),
            thread.clone(),
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                text,
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
            true,
            dedup_key,
            ts(created_at),
        )
    }

    #[test]
    fn in_memory_pragmas_and_schema_version_are_expected() {
        let storage = Storage::open_in_memory().expect("open storage");
        assert_eq!(
            storage.schema_version().expect("schema version"),
            migrations::CURRENT_SCHEMA_VERSION
        );
        let pragmas = storage.pragmas().expect("pragmas");
        assert_eq!(pragmas.journal_mode.to_ascii_lowercase(), "memory");
        assert_eq!(pragmas.synchronous, 2);
        assert_eq!(pragmas.recursive_triggers, 1);
    }

    #[test]
    fn event_log_rejects_sql_update_delete_and_replace() {
        let storage = Storage::open_in_memory().expect("open storage");
        let bot = Bot::new(bot_id(1), Some("assistant".to_owned()), ts(1));
        storage.create_bot(&bot).expect("create bot");

        let update_error = storage
            .execute_for_test("UPDATE event_log SET kind = 'tampered' WHERE seq = 1")
            .expect_err("update must be rejected");
        assert!(matches!(update_error, StorageError::Sqlite(_)));
        let delete_error = storage
            .execute_for_test("DELETE FROM event_log WHERE seq = 1")
            .expect_err("delete must be rejected");
        assert!(matches!(delete_error, StorageError::Sqlite(_)));
        let replace_error = storage
            .execute_for_test(
                "INSERT OR REPLACE INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
                 VALUES (1, 'tampered', 'bot_x', NULL, '{}', 0)",
            )
            .expect_err("replace must be rejected");
        assert!(matches!(replace_error, StorageError::Sqlite(_)));
        let duplicate_insert = storage
            .execute_for_test(
                "INSERT INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
                 VALUES (1, 'tampered', 'bot_x', NULL, '{}', 0)",
            )
            .expect_err("duplicate insert must be rejected");
        assert!(matches!(duplicate_insert, StorageError::Sqlite(_)));

        let events = storage
            .read_events(&EventQuery::default())
            .expect("read events");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::BotCreated);
    }

    #[test]
    fn rebuild_rolls_back_when_event_log_is_corrupt() {
        let storage = Storage::open_in_memory().expect("open storage");
        let bot = Bot::new(bot_id(1), Some("assistant".to_owned()), ts(1));
        let thread = Thread::new(thread_id(1), bot_id(1), Some("main".to_owned()), ts(2));
        storage.create_bot(&bot).expect("create bot");
        storage.create_thread(&thread).expect("create thread");
        storage
            .execute_for_test(
                "INSERT INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
                 VALUES (3, 'bogus.kind', 'bot_0190a1b2-c3d4-7e5f-8a9b-000000000001', NULL, '{}', 3)",
            )
            .expect("insert corrupt event row");

        let error = storage
            .rebuild_projections()
            .expect_err("rebuild must fail on corrupt event");
        assert!(matches!(error, StorageError::InvalidEvent(_)));
        assert_eq!(storage.list_bots().expect("bots"), vec![bot]);
        assert_eq!(
            storage.list_threads(&bot_id(1)).expect("threads"),
            vec![thread]
        );
    }

    #[test]
    fn rebuild_restores_manually_cleared_projections() {
        let storage = Storage::open_in_memory().expect("open storage");
        let bot = Bot::new(bot_id(1), Some("assistant".to_owned()), ts(100));
        let thread = Thread::new(thread_id(1), bot_id(1), Some("main".to_owned()), ts(101));
        storage.create_bot(&bot).expect("create bot");
        storage.create_thread(&thread).expect("create thread");
        let input = message(1, thread.id(), "hello", "dedup-1", 102);
        storage.enqueue_message(&input).expect("enqueue");
        let reply = message(2, thread.id(), "reply", "reply-1", 104);
        let commit = StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply,
            finish_reason: FinishReason::Stop,
            usage: Some(json!({"total_tokens": 4})),
            consumed_message_ids: vec![input.id().clone()],
            created_at: ts(105),
        };
        storage.commit_step(commit).expect("commit step");

        let before_history = storage.thread_history(thread.id()).expect("history");
        let before_inbox = storage.inbox(thread.id()).expect("inbox");
        let before_trace = storage.model_trace(thread.id()).expect("trace");
        let before_checkpoints = storage.checkpoints(thread.id()).expect("checkpoints");
        let before_bots = storage.list_bots().expect("bots");
        let before_threads = storage.list_threads(bot.id()).expect("threads");
        let last_seq = storage.last_seq().expect("last seq");

        storage
            .execute_for_test(
                "DELETE FROM checkpoints;
                 DELETE FROM model_responses;
                 DELETE FROM model_requests;
                 DELETE FROM thread_history;
                 DELETE FROM inbox;
                 DELETE FROM messages;
                 DELETE FROM threads;
                 DELETE FROM bots;",
            )
            .expect("clear projections");
        assert!(storage.list_bots().expect("bots after clear").is_empty());
        assert!(
            storage
                .get_thread(thread.id())
                .expect("thread after clear")
                .is_none()
        );

        let report = storage.rebuild_projections().expect("rebuild");
        assert_eq!(report.events_replayed, last_seq);
        assert_eq!(storage.list_bots().expect("bots"), before_bots);
        assert_eq!(
            storage.list_threads(bot.id()).expect("threads"),
            before_threads
        );
        assert_eq!(
            storage.thread_history(thread.id()).expect("history"),
            before_history
        );
        assert_eq!(storage.inbox(thread.id()).expect("inbox"), before_inbox);
        assert_eq!(
            storage.model_trace(thread.id()).expect("trace"),
            before_trace
        );
        assert_eq!(
            storage.checkpoints(thread.id()).expect("checkpoints"),
            before_checkpoints
        );
    }
}
