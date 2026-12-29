//! Event projection application and transactional invariant validation.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use crate::event::{CopiedFrom, EventKind};
use crate::payload::{
    self, ErrorPayload, ParsedPayload, ThreadForkedPayload, ThreadTombstonePayload,
    TombstoneCauseKindPayload, TombstoneOperationPayload,
};
use agos_domain::{
    BotId, ContentBlock, InboxItem, InboxItemType, JobStatus, Message, MessageId, MessageItemType,
    NotificationState, ThreadId, ThreadStatus, Timestamp, ToolCallId,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

type TurnStateRow = (Option<i64>, Option<i64>, Option<i64>, String);
type TurnCheckpointRow = (Option<i64>, Option<i64>, Option<i64>, Option<i64>, String);

pub(crate) fn ts_to_i64(timestamp: Timestamp) -> Result<i64, StorageError> {
    i64::try_from(timestamp.as_unix_millis())
        .map_err(|_| StorageError::TimestampOutOfRange(timestamp.as_unix_millis()))
}

pub(crate) fn u64_to_i64(value: u64) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|_| StorageError::InvalidArgument(format!("value {value} exceeds SQLite integer")))
}

pub(crate) fn u64_from_i64(value: i64) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| {
        StorageError::InvalidEvent(format!(
            "negative SQLite integer {value} where u64 expected"
        ))
    })
}

pub(crate) fn effective_dedup_key_string(dedup_key: &str, id: &str) -> String {
    if dedup_key.is_empty() {
        id.to_owned()
    } else {
        dedup_key.to_owned()
    }
}

fn require_thread_id(
    thread_id: Option<&ThreadId>,
    kind: EventKind,
) -> Result<&ThreadId, StorageError> {
    thread_id.ok_or_else(|| {
        StorageError::InvalidEvent(format!("{} requires a thread_id", kind.as_str()))
    })
}

fn require_no_thread(thread_id: Option<&ThreadId>, kind: EventKind) -> Result<(), StorageError> {
    if thread_id.is_some() {
        return Err(StorageError::InvalidEvent(format!(
            "{} must not carry a thread_id",
            kind.as_str()
        )));
    }
    Ok(())
}

pub(crate) fn load_bot_status(
    conn: &Connection,
    bot_id: &BotId,
) -> Result<(String, u8, Option<String>), StorageError> {
    let row: Option<(String, i64, Option<String>)> = conn
        .query_row(
            "SELECT status, priority, name FROM bots WHERE id = ?1",
            params![bot_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let (status, priority, name) = row.ok_or_else(|| StorageError::NotFound {
        entity: "bot",
        id: bot_id.to_string(),
    })?;
    let priority = u8::try_from(priority)
        .map_err(|_| StorageError::InvalidEvent(format!("invalid bot priority {priority}")))?;
    Ok((status, priority, name))
}

fn ensure_bot_active(conn: &Connection, bot_id: &BotId) -> Result<(u8,), StorageError> {
    let (status, priority, _) = load_bot_status(conn, bot_id)?;
    if status != "active" {
        return Err(StorageError::Conflict(format!("bot {bot_id} is deleted")));
    }
    Ok((priority,))
}

fn load_thread_meta(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<(BotId, Option<ThreadId>, u8, ThreadStatus), StorageError> {
    let row: Option<(String, Option<String>, i64, String)> = conn
        .query_row(
            "SELECT bot_id, parent_thread_id, priority, status FROM threads WHERE id = ?1",
            params![thread_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let (bot_id, parent, priority, status) = row.ok_or_else(|| StorageError::NotFound {
        entity: "thread",
        id: thread_id.to_string(),
    })?;
    let bot_id = payload::parse_bot_id(&bot_id)?;
    let parent = parent
        .as_deref()
        .map(payload::parse_thread_id)
        .transpose()?;
    let priority = u8::try_from(priority)
        .map_err(|_| StorageError::InvalidEvent(format!("invalid thread priority {priority}")))?;
    let status = ThreadStatus::parse(&status).map_err(StorageError::InvalidEvent)?;
    Ok((bot_id, parent, priority, status))
}

fn ensure_thread_writable(
    conn: &Connection,
    thread_id: &ThreadId,
    bot_id: &BotId,
    kind: EventKind,
) -> Result<(), StorageError> {
    let (owner, _parent, _priority, status) = load_thread_meta(conn, thread_id)?;
    if &owner != bot_id {
        return Err(StorageError::InvalidEvent(format!(
            "event bot {bot_id} does not own thread {thread_id}"
        )));
    }
    let (bot_status, _, _) = load_bot_status(conn, bot_id)?;
    match status {
        ThreadStatus::Deleted => {
            return Err(StorageError::Conflict(format!(
                "thread {thread_id} is deleted; {} cannot be appended",
                kind.as_str()
            )));
        }
        ThreadStatus::Terminated => {
            if kind != EventKind::ThreadDeleted {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} is terminated; {} cannot be appended",
                    kind.as_str()
                )));
            }
        }
        ThreadStatus::Active => {}
    }
    if bot_status != "active" && kind != EventKind::ThreadDeleted && kind != EventKind::BotDeleted {
        return Err(StorageError::Conflict(format!(
            "bot {bot_id} is deleted; {} cannot be appended",
            kind.as_str()
        )));
    }
    Ok(())
}

fn ensure_message_exists_in_thread(
    conn: &Connection,
    thread_id: &ThreadId,
    message_id: &MessageId,
) -> Result<(), StorageError> {
    let owner: Option<String> = conn
        .query_row(
            "SELECT thread_id FROM messages WHERE id = ?1",
            params![message_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    match owner {
        Some(owner) if owner == thread_id.as_str() => Ok(()),
        Some(owner) => Err(StorageError::InvalidEvent(format!(
            "message {message_id} belongs to thread {owner}, not {thread_id}"
        ))),
        None => Err(StorageError::InvalidEvent(format!(
            "message {message_id} does not exist in thread {thread_id}"
        ))),
    }
}

fn insert_message_row(
    conn: &Connection,
    message: &Message,
    seq: i64,
    created_at: i64,
) -> Result<(), StorageError> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT thread_id FROM messages WHERE id = ?1",
            params![message.id().as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing.is_some() {
        return Err(StorageError::Conflict(format!(
            "message {} already exists",
            message.id()
        )));
    }
    let dedup_key = effective_dedup_key_string(message.dedup_key(), message.id().as_str());
    let duplicate_dedup: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM messages WHERE thread_id = ?1 AND dedup_key = ?2",
            params![message.thread_id().as_str(), dedup_key],
            |row| row.get(0),
        )
        .optional()?;
    if duplicate_dedup.is_some() {
        return Err(StorageError::Conflict(format!(
            "thread {} already has dedup key {dedup_key}",
            message.thread_id()
        )));
    }
    let message_json = serde_json::to_string(&payload::MessagePayload::from_domain(message)?)?;
    let item_type = message.item_type().map(MessageItemType::as_str);
    conn.execute(
        "INSERT INTO messages
         (id, thread_id, message_json, item_type, wake, dedup_key, created_at, first_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            message.id().as_str(),
            message.thread_id().as_str(),
            message_json,
            item_type,
            i64::from(message.wake()),
            dedup_key,
            created_at,
            seq
        ],
    )?;
    conn.execute(
        "INSERT INTO thread_history (thread_id, seq, message_id)
         VALUES (?1, ?2, ?3)",
        params![message.thread_id().as_str(), seq, message.id().as_str()],
    )?;
    Ok(())
}

fn validate_appended_message_shape(
    conn: &Connection,
    thread_id: &ThreadId,
    message: &Message,
    read_only: bool,
) -> Result<(), StorageError> {
    let has_tool_result = message
        .content()
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolResult { .. }));
    let is_tool_source = matches!(message.source(), agos_domain::MessageSource::Tool { .. });
    if !has_tool_result && !is_tool_source {
        return Ok(());
    }
    if message.content().len() != 1 {
        return Err(StorageError::InvalidEvent(
            "tool result message must contain exactly one ToolResult block".to_owned(),
        ));
    }
    let ContentBlock::ToolResult {
        call_id,
        is_error,
        provenance,
        ..
    } = &message.content()[0]
    else {
        return Err(StorageError::InvalidEvent(
            "tool result message must contain a ToolResult block".to_owned(),
        ));
    };
    let agos_domain::MessageSource::Tool { name: source_name } = message.source() else {
        return Err(StorageError::InvalidEvent(
            "tool result message source must be tool {name}".to_owned(),
        ));
    };
    let agos_domain::Provenance::Tool {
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
    if message.wake() {
        return Err(StorageError::InvalidEvent(
            "tool result message must have wake=false".to_owned(),
        ));
    }
    let effective_dedup = effective_dedup_key_string(message.dedup_key(), message.id().as_str());
    if effective_dedup != call_id.as_str() {
        return Err(StorageError::InvalidEvent(format!(
            "tool result message dedup_key {effective_dedup} must equal call_id {call_id}"
        )));
    }
    if read_only {
        return Ok(());
    }
    let row: Option<(String, String, String, Option<String>)> = conn
        .query_row(
            "SELECT thread_id, tool_name, status, error_json FROM tool_calls WHERE call_id = ?1",
            params![call_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let (row_thread, tool_name, status, error_json) = row.ok_or_else(|| {
        StorageError::InvalidEvent(format!(
            "tool result message references unknown tool call {call_id}"
        ))
    })?;
    if row_thread != thread_id.as_str() {
        return Err(StorageError::InvalidEvent(format!(
            "tool result message call {call_id} belongs to another thread"
        )));
    }
    if tool_name != *source_name {
        return Err(StorageError::InvalidEvent(format!(
            "tool result message tool_name {source_name} does not match call tool_name {tool_name}"
        )));
    }
    match status.as_str() {
        "failed" => {
            if !is_error {
                return Err(StorageError::InvalidEvent(
                    "failed tool call result message must have is_error=true".to_owned(),
                ));
            }
        }
        "completed" => {
            let expected_error = error_json.is_some();
            if *is_error != expected_error {
                return Err(StorageError::InvalidEvent(
                    "tool result message is_error does not match tool.call.completed status"
                        .to_owned(),
                ));
            }
        }
        other => {
            return Err(StorageError::Conflict(format!(
                "tool result message cannot be appended while call {call_id} status is {other}"
            )));
        }
    }
    Ok(())
}

fn load_pending_inbox(
    conn: &Connection,
    thread_id: &ThreadId,
    inbox_id: &MessageId,
) -> Result<(InboxItem, i64), StorageError> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT item_json, enqueue_seq FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
            params![inbox_id.as_str(), thread_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (item_json, enqueue_seq) = row.ok_or_else(|| {
        StorageError::InvalidEvent(format!(
            "pending inbox item {inbox_id} does not exist in thread {thread_id}"
        ))
    })?;
    let payload: payload::InboxItemPayload = serde_json::from_str(&item_json)?;
    let item = payload.into_domain()?;
    Ok((item, enqueue_seq))
}

fn update_notification_state_for_inbox(
    conn: &Connection,
    inbox_id: &MessageId,
    from: NotificationState,
    to: NotificationState,
) -> Result<(), StorageError> {
    let state: Option<(String, String)> = conn
        .query_row(
            "SELECT job_id, notification_state FROM background_jobs WHERE notification_id = ?1",
            params![inbox_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((job_id, raw_state)) = state {
        let current = NotificationState::parse(&raw_state).map_err(StorageError::InvalidEvent)?;
        if current == from {
            conn.execute(
                "UPDATE background_jobs SET notification_state = ?1 WHERE job_id = ?2",
                params![to.as_str(), job_id],
            )?;
        }
    }
    Ok(())
}

fn load_job_notification_state(
    conn: &Connection,
    notification_id: &MessageId,
) -> Result<Option<(ToolCallId, NotificationState)>, StorageError> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT job_id, notification_state FROM background_jobs WHERE notification_id = ?1",
            params![notification_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(job_id, state)| {
        Ok((
            payload::parse_tool_call_id(&job_id)?,
            NotificationState::parse(&state).map_err(StorageError::InvalidEvent)?,
        ))
    })
    .transpose()
}

fn refresh_fork_state_from_copied(
    conn: &Connection,
    thread_id: &ThreadId,
    copied_from: &CopiedFrom,
) -> Result<(), StorageError> {
    let source_seq = u64_to_i64(copied_from.source_seq)?;
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM fork_state WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if exists.is_some() {
        conn.execute(
            "UPDATE fork_state SET source_seq = MAX(COALESCE(source_seq, 0), ?1) WHERE thread_id = ?2",
            params![source_seq, thread_id.as_str()],
        )?;
    } else {
        conn.execute(
            "INSERT INTO fork_state (thread_id, source_thread_id, source_seq, finalized)
             VALUES (?1, ?2, ?3, 0)",
            params![
                thread_id.as_str(),
                copied_from.source_thread_id.as_str(),
                source_seq
            ],
        )?;
    }
    Ok(())
}

fn is_read_only_fork_event(
    conn: &Connection,
    thread_id: &ThreadId,
    kind: EventKind,
    copied_from: Option<&CopiedFrom>,
) -> Result<bool, StorageError> {
    if copied_from.is_some() {
        return Ok(true);
    }
    if kind == EventKind::ThreadForked || kind == EventKind::ThreadCreated {
        return Ok(false);
    }
    let row: Option<(i64,)> = conn
        .query_row(
            "SELECT finalized FROM fork_state WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| Ok((row.get(0)?,)),
        )
        .optional()?;
    Ok(matches!(row, Some((0,))))
}

fn validate_copied_event(
    conn: &Connection,
    thread_id: &ThreadId,
    bot_id: &BotId,
    kind: EventKind,
    copied_from: &CopiedFrom,
) -> Result<(), StorageError> {
    if copied_from.source_thread_id == *thread_id {
        return Err(StorageError::InvalidEvent(
            "copied_from source_thread_id must differ from event thread".to_owned(),
        ));
    }
    match kind {
        EventKind::ThreadCreated
        | EventKind::ThreadForked
        | EventKind::ThreadTerminated
        | EventKind::ThreadDeleted
        | EventKind::BotDeleted => {
            return Err(StorageError::InvalidEvent(format!(
                "{} cannot be copied from a fork source",
                kind.as_str()
            )));
        }
        _ => {}
    }
    let source_seq = u64_to_i64(copied_from.source_seq)?;
    let row: Option<(String, String, Option<String>)> = conn
        .query_row(
            "SELECT kind, bot_id, thread_id FROM event_log WHERE seq = ?1",
            params![source_seq],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let (source_kind, source_bot, source_thread) = row.ok_or_else(|| {
        StorageError::InvalidEvent(format!(
            "copied_from source seq {} does not exist",
            copied_from.source_seq
        ))
    })?;
    if source_kind != kind.as_str() {
        return Err(StorageError::InvalidEvent(format!(
            "copied event kind {} does not match source kind {source_kind} at seq {}",
            kind.as_str(),
            copied_from.source_seq
        )));
    }
    if source_bot != bot_id.as_str() {
        return Err(StorageError::InvalidEvent(
            "copied event bot does not match source bot".to_owned(),
        ));
    }
    if source_thread.as_deref() != Some(copied_from.source_thread_id.as_str()) {
        return Err(StorageError::InvalidEvent(
            "copied event source thread does not match source event thread".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn apply_projection(
    conn: &Connection,
    seq: u64,
    bot_id: &BotId,
    thread_id: Option<&ThreadId>,
    parsed: ParsedPayload,
    created_at: Timestamp,
    copied_from: Option<&CopiedFrom>,
) -> Result<(), StorageError> {
    let seq_i64 = u64_to_i64(seq)?;
    let created_i64 = ts_to_i64(created_at)?;
    let kind = parsed_kind(&parsed);
    let read_only = if let Some(thread_id) = thread_id {
        is_read_only_fork_event(conn, thread_id, kind, copied_from)?
    } else {
        false
    };
    if let Some(copied_from) = copied_from {
        let thread_id = require_thread_id(thread_id, kind)?;
        let finalized: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM fork_records WHERE thread_id = ?1",
                params![thread_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if finalized.is_some() {
            return Err(StorageError::InvalidEvent(
                "copied_from event cannot appear after thread.forked".to_owned(),
            ));
        }
        validate_copied_event(conn, thread_id, bot_id, kind, copied_from)?;
        refresh_fork_state_from_copied(conn, thread_id, copied_from)?;
    }
    match parsed {
        ParsedPayload::BotCreated(payload) => {
            require_no_thread(thread_id, kind)?;
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM bots WHERE id = ?1",
                    params![bot_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} already exists"
                )));
            }
            conn.execute(
                "INSERT INTO bots (id, name, priority, status, created_at, created_seq)
                 VALUES (?1, ?2, ?3, 'active', ?4, ?5)",
                params![
                    bot_id.as_str(),
                    payload.name,
                    i64::from(payload.priority),
                    created_i64,
                    seq_i64
                ],
            )?;
        }
        ParsedPayload::ThreadCreated(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            let (bot_priority,) = ensure_bot_active(conn, bot_id)?;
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
            let parent = payload
                .parent_thread_id
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?;
            if let Some(parent_id) = &parent {
                if parent_id == thread_id {
                    return Err(StorageError::InvalidEvent(
                        "thread cannot be its own parent".to_owned(),
                    ));
                }
                let (parent_bot, _, parent_priority, parent_status) =
                    load_thread_meta(conn, parent_id)?;
                if parent_bot != *bot_id {
                    return Err(StorageError::InvalidEvent(format!(
                        "parent thread {parent_id} belongs to another bot"
                    )));
                }
                if parent_status != ThreadStatus::Active {
                    return Err(StorageError::Conflict(format!(
                        "parent thread {parent_id} is not active"
                    )));
                }
                agos_domain::Thread::validate_child_priority(parent_priority, payload.priority)
                    .map_err(StorageError::InvalidEvent)?;
            } else if payload.priority != bot_priority {
                return Err(StorageError::InvalidEvent(format!(
                    "root thread priority {} must inherit bot priority {bot_priority}",
                    payload.priority
                )));
            }
            conn.execute(
                "INSERT INTO threads
                 (id, bot_id, title, parent_thread_id, priority, status, created_at, created_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'active', ?6, ?7)",
                params![
                    thread_id.as_str(),
                    bot_id.as_str(),
                    payload.title,
                    parent.as_ref().map(ThreadId::as_str),
                    i64::from(payload.priority),
                    created_i64,
                    seq_i64
                ],
            )?;
        }
        ParsedPayload::ThreadForked(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            validate_thread_forked(conn, seq_i64, thread_id, bot_id, created_i64, payload)?;
        }
        ParsedPayload::InboxEnqueued(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let mut item = payload.item.into_domain()?;
            item.dedup_key = effective_dedup_key_string(&item.dedup_key, item.id.as_str());
            let item_type = item.item_type.as_str();
            let existing_id: Option<String> = conn
                .query_row(
                    "SELECT id FROM messages WHERE id = ?1",
                    params![item.id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing_id.is_some() {
                return Err(StorageError::Conflict(format!(
                    "message {} already exists",
                    item.id
                )));
            }
            let duplicate_dedup: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM inbox_items WHERE thread_id = ?1 AND dedup_key = ?2",
                    params![thread_id.as_str(), item.dedup_key],
                    |row| row.get(0),
                )
                .optional()?;
            if duplicate_dedup.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already has pending dedup key {}",
                    item.dedup_key
                )));
            }
            let dup_message_dedup: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM messages WHERE thread_id = ?1 AND dedup_key = ?2",
                    params![thread_id.as_str(), item.dedup_key],
                    |row| row.get(0),
                )
                .optional()?;
            if dup_message_dedup.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already has delivered dedup key {}",
                    item.dedup_key
                )));
            }
            if let Some((_job_id, state)) = load_job_notification_state(conn, &item.id)? {
                match state {
                    NotificationState::Pending => {
                        conn.execute(
                            "UPDATE background_jobs SET notification_state = 'admitted'
                             WHERE notification_id = ?1",
                            params![item.id.as_str()],
                        )?;
                    }
                    NotificationState::ConsumedByWait
                    | NotificationState::Cancelled
                    | NotificationState::Delivered => {
                        return Err(StorageError::InvalidEvent(format!(
                            "cannot enqueue notification {} whose state is {}",
                            item.id,
                            state.as_str()
                        )));
                    }
                    NotificationState::Admitted | NotificationState::None => {
                        return Err(StorageError::Conflict(format!(
                            "notification {} is in unexpected state {}",
                            item.id,
                            state.as_str()
                        )));
                    }
                }
            }
            let item_payload = payload::InboxItemPayload::from_domain(&item)?;
            let item_json = serde_json::to_string(&item_payload)?;
            conn.execute(
                "INSERT INTO inbox_items
                 (id, thread_id, item_type, delivery, wake, item_json, dedup_key, created_at, enqueue_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    item.id.as_str(),
                    thread_id.as_str(),
                    item_type,
                    item.delivery.as_str(),
                    i64::from(item.wake),
                    item_json,
                    item.dedup_key,
                    created_i64,
                    seq_i64
                ],
            )?;
            if item.wake {
                conn.execute(
                    "INSERT INTO wake_signals (seq, thread_id, created_at) VALUES (?1, ?2, ?3)",
                    params![seq_i64, thread_id.as_str(), created_i64],
                )?;
            }
        }
        ParsedPayload::InboxDelivered(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let inbox_id = payload::parse_message_id(&payload.inbox_id)?;
            let payload_item_type = payload.item_type.into_domain();
            let (pending_item, _) = load_pending_inbox(conn, thread_id, &inbox_id)?;
            if pending_item.item_type != payload_item_type {
                return Err(StorageError::InvalidEvent(format!(
                    "inbox.delivered item_type {} does not match pending inbox type {}",
                    payload_item_type.as_str(),
                    pending_item.item_type.as_str()
                )));
            }
            let message = payload.message.into_domain()?;
            if message.id() != &inbox_id {
                return Err(StorageError::InvalidEvent(format!(
                    "inbox.delivered message id {} does not match inbox_id {inbox_id}",
                    message.id()
                )));
            }
            if message.thread_id() != thread_id {
                return Err(StorageError::InvalidEvent(format!(
                    "inbox.delivered message thread {} does not match event thread {thread_id}",
                    message.thread_id()
                )));
            }
            if message.item_type()
                != Some(match payload_item_type {
                    InboxItemType::User => MessageItemType::User,
                    InboxItemType::Synthetic => MessageItemType::Synthetic,
                })
            {
                return Err(StorageError::InvalidEvent(
                    "inbox.delivered message.item_type does not match item_type".to_owned(),
                ));
            }
            let metadata_matches =
                payload::metadata_json_equal(message.metadata(), pending_item.metadata.as_deref())?;
            if message.source() != &pending_item.source
                || message.content() != pending_item.content.as_slice()
                || message.wake() != pending_item.wake
                || !metadata_matches
                || message.created_at() != pending_item.created_at
                || effective_dedup_key_string(message.dedup_key(), message.id().as_str())
                    != pending_item.dedup_key
            {
                return Err(StorageError::InvalidEvent(
                    "inbox.delivered message payload does not match pending inbox item".to_owned(),
                ));
            }
            conn.execute(
                "DELETE FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                params![inbox_id.as_str(), thread_id.as_str()],
            )?;
            insert_message_row(conn, &message, seq_i64, created_i64)?;
            update_notification_state_for_inbox(
                conn,
                &inbox_id,
                NotificationState::Admitted,
                NotificationState::Delivered,
            )?;
        }
        ParsedPayload::InboxCancelled(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let inbox_id = payload::parse_message_id(&payload.inbox_id)?;
            load_pending_inbox(conn, thread_id, &inbox_id)?;
            conn.execute(
                "DELETE FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                params![inbox_id.as_str(), thread_id.as_str()],
            )?;
            let target = match payload.reason {
                payload::InboxCancelReasonPayload::User => NotificationState::Cancelled,
                payload::InboxCancelReasonPayload::WaitConsumed => {
                    NotificationState::ConsumedByWait
                }
            };
            update_notification_state_for_inbox(
                conn,
                &inbox_id,
                NotificationState::Admitted,
                target,
            )?;
        }
        ParsedPayload::InboxDeliveryChanged(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let inbox_id = payload::parse_message_id(&payload.inbox_id)?;
            let delivery = payload.delivery.into_domain();
            let (mut item, _) = load_pending_inbox(conn, thread_id, &inbox_id)?;
            item.delivery = delivery;
            let item_json = serde_json::to_string(&payload::InboxItemPayload::from_domain(&item)?)?;
            conn.execute(
                "UPDATE inbox_items SET delivery = ?1, item_json = ?2
                 WHERE id = ?3 AND thread_id = ?4",
                params![
                    delivery.as_str(),
                    item_json,
                    inbox_id.as_str(),
                    thread_id.as_str()
                ],
            )?;
            if delivery == agos_domain::DeliveryMode::Steer {
                conn.execute(
                    "INSERT INTO wake_signals (seq, thread_id, created_at) VALUES (?1, ?2, ?3)",
                    params![seq_i64, thread_id.as_str(), created_i64],
                )?;
            }
        }
        ParsedPayload::ModelRequested(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let (turn_id, trigger_message_id, reply_message_id, message_ids) = payload.parse()?;
            ensure_message_exists_in_thread(conn, thread_id, &trigger_message_id)?;
            if !message_ids.is_empty() && !message_ids.contains(&trigger_message_id) {
                return Err(StorageError::InvalidEvent(format!(
                    "model.requested trigger message {trigger_message_id} is not included in message_ids"
                )));
            }
            for message_id in &message_ids {
                ensure_message_exists_in_thread(conn, thread_id, message_id)?;
            }
            let turn_exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), turn_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if turn_exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "turn {turn_id} already exists in thread {thread_id}"
                )));
            }
            let open_turn: Option<String> = conn
                .query_row(
                    "SELECT turn_id FROM turns
                     WHERE thread_id = ?1 AND requested_seq IS NOT NULL
                       AND responded_seq IS NULL AND failed_seq IS NULL
                     LIMIT 1",
                    params![thread_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(open_turn) = open_turn {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already has open turn {open_turn}"
                )));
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
            conn.execute(
                "INSERT INTO turns
                 (thread_id, turn_id, bot_id, trigger_message_id, reply_message_id,
                  message_ids_json, requested_seq, requested_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    thread_id.as_str(),
                    turn_id.as_str(),
                    bot_id.as_str(),
                    trigger_message_id.as_str(),
                    reply_message_id.as_str(),
                    message_ids_json,
                    seq_i64,
                    created_i64
                ],
            )?;
        }
        ParsedPayload::ModelResponded(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let turn_id = payload::parse_turn_id(&payload.turn_id)?;
            let reply_message_id = payload::parse_message_id(&payload.reply_message_id)?;
            let _content = payload
                .content
                .iter()
                .cloned()
                .map(payload::ContentBlockPayload::into_domain)
                .collect::<Result<Vec<ContentBlock>, _>>()?;
            let content_json = serde_json::to_string(&payload.content)?;
            let usage_json = payload
                .usage
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let turn: Option<TurnStateRow> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, failed_seq, reply_message_id
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), turn_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let (requested_seq, responded_seq, failed_seq, turn_reply_id) =
                turn.ok_or_else(|| {
                    StorageError::InvalidEvent(format!(
                        "model.responded references unknown turn {turn_id} in thread {thread_id}"
                    ))
                })?;
            if requested_seq.is_none() {
                return Err(StorageError::InvalidEvent(format!(
                    "model.responded turn {turn_id} has no model.requested"
                )));
            }
            if responded_seq.is_some() || failed_seq.is_some() {
                return Err(StorageError::Conflict(format!(
                    "turn {turn_id} already has a terminal model event"
                )));
            }
            if turn_reply_id != reply_message_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "model.responded reply_message_id {reply_message_id} does not match turn reply {turn_reply_id}"
                )));
            }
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
            conn.execute(
                "UPDATE turns
                 SET responded_seq = ?1, content_json = ?2, finish_reason = ?3, usage_json = ?4
                 WHERE thread_id = ?5 AND turn_id = ?6
                   AND responded_seq IS NULL AND failed_seq IS NULL",
                params![
                    seq_i64,
                    content_json,
                    payload.finish_reason.as_str(),
                    usage_json,
                    thread_id.as_str(),
                    turn_id.as_str()
                ],
            )?;
        }
        ParsedPayload::ModelFailed(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let (turn_id, trigger_message_id, reply_message_id) = payload.parse()?;
            let error = payload.error.into_domain()?;
            ensure_message_exists_in_thread(conn, thread_id, &trigger_message_id)?;
            let error_json = serde_json::to_string(&ErrorPayload::from_domain(&error))?;
            let turn: Option<TurnStateRow> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, failed_seq, reply_message_id
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), turn_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            if let Some((_requested, responded_seq, failed_seq, reply_id)) = turn {
                if responded_seq.is_some() || failed_seq.is_some() {
                    return Err(StorageError::Conflict(format!(
                        "turn {turn_id} already has a terminal model event"
                    )));
                }
                if reply_id != reply_message_id.as_str() {
                    return Err(StorageError::InvalidEvent(format!(
                        "model.failed reply_message_id {reply_message_id} does not match turn reply {reply_id}"
                    )));
                }
                conn.execute(
                    "UPDATE turns SET failed_seq = ?1, error_json = ?2
                     WHERE thread_id = ?3 AND turn_id = ?4
                       AND responded_seq IS NULL AND failed_seq IS NULL",
                    params![seq_i64, error_json, thread_id.as_str(), turn_id.as_str()],
                )?;
            } else {
                conn.execute(
                    "INSERT INTO turns
                     (thread_id, turn_id, bot_id, trigger_message_id, reply_message_id,
                      requested_seq, requested_at, failed_seq, error_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, NULL, NULL, ?6, ?7)",
                    params![
                        thread_id.as_str(),
                        turn_id.as_str(),
                        bot_id.as_str(),
                        trigger_message_id.as_str(),
                        reply_message_id.as_str(),
                        seq_i64,
                        error_json
                    ],
                )?;
            }
        }
        ParsedPayload::MessageAppended(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let message = payload.into_domain()?;
            if message.thread_id() != thread_id {
                return Err(StorageError::InvalidEvent(format!(
                    "message thread {} does not match event thread {thread_id}",
                    message.thread_id()
                )));
            }
            if message.item_type().is_some() {
                return Err(StorageError::InvalidEvent(
                    "message.appended non-inbox message must have item_type null".to_owned(),
                ));
            }
            validate_appended_message_shape(conn, thread_id, &message, read_only)?;
            insert_message_row(conn, &message, seq_i64, created_i64)?;
        }
        ParsedPayload::StepCheckpointed(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let (turn_id, reply_message_id, consumed_message_ids) = payload.parse()?;
            let mut seen = HashSet::new();
            for message_id in &consumed_message_ids {
                if !seen.insert(message_id.clone()) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate message id {message_id} in step.checkpointed"
                    )));
                }
            }
            let turn: Option<TurnCheckpointRow> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, failed_seq, checkpointed_seq, reply_message_id
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), turn_id.as_str()],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )
                .optional()?;
            let (requested_seq, responded_seq, failed_seq, checkpointed_seq, turn_reply_id) = turn
                .ok_or_else(|| {
                    StorageError::InvalidEvent(format!(
                        "step.checkpointed references unknown turn {turn_id} in thread {thread_id}"
                    ))
                })?;
            if requested_seq.is_none() || responded_seq.is_none() || failed_seq.is_some() {
                return Err(StorageError::InvalidEvent(format!(
                    "step.checkpointed turn {turn_id} must have a model response and no terminal failure"
                )));
            }
            if checkpointed_seq.is_some() {
                return Err(StorageError::Conflict(format!(
                    "turn {turn_id} is already checkpointed"
                )));
            }
            if turn_reply_id != reply_message_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "step.checkpointed reply_message_id {reply_message_id} does not match turn reply {turn_reply_id}"
                )));
            }
            let reply_in_history: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM messages WHERE id = ?1 AND thread_id = ?2",
                    params![reply_message_id.as_str(), thread_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if reply_in_history.is_none() {
                return Err(StorageError::InvalidEvent(format!(
                    "checkpoint reply message {reply_message_id} is not in thread {thread_id} history"
                )));
            }
            for message_id in &consumed_message_ids {
                let item_type: Option<Option<String>> = conn
                    .query_row(
                        "SELECT item_type FROM messages WHERE id = ?1 AND thread_id = ?2",
                        params![message_id.as_str(), thread_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                match item_type {
                    Some(Some(_)) => {}
                    Some(None) => {
                        return Err(StorageError::InvalidEvent(format!(
                            "checkpoint consumed message {message_id} is not an inbox-delivered message"
                        )));
                    }
                    None => {
                        return Err(StorageError::InvalidEvent(format!(
                            "checkpoint consumed message {message_id} is not in thread {thread_id} history"
                        )));
                    }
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
            conn.execute(
                "UPDATE turns SET checkpointed_seq = ?1
                 WHERE thread_id = ?2 AND turn_id = ?3 AND checkpointed_seq IS NULL",
                params![seq_i64, thread_id.as_str(), turn_id.as_str()],
            )?;
        }
        ParsedPayload::ExecutionInterrupted(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if payload.reason != "user" {
                return Err(StorageError::InvalidEvent(format!(
                    "execution.interrupted reason must be \"user\", got {:?}",
                    payload.reason
                )));
            }
            conn.execute(
                "INSERT INTO execution_interruptions (seq, bot_id, thread_id, reason, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    payload.reason,
                    created_i64
                ],
            )?;
        }
        ParsedPayload::TurnResumed(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let trigger_message_id = payload::parse_message_id(&payload.trigger_message_id)?;
            ensure_message_exists_in_thread(conn, thread_id, &trigger_message_id)?;
            if payload.attempt == 0 {
                return Err(StorageError::InvalidEvent(
                    "turn.resumed attempt must be >= 1".to_owned(),
                ));
            }
            let existing: i64 = conn.query_row(
                "SELECT COUNT(*) FROM turn_resumes WHERE thread_id = ?1 AND trigger_message_id = ?2",
                params![thread_id.as_str(), trigger_message_id.as_str()],
                |row| row.get(0),
            )?;
            let expected = u32::try_from(existing)
                .map_err(|_| StorageError::InvalidEvent("resume counter overflow".to_owned()))?
                .checked_add(1)
                .ok_or_else(|| StorageError::InvalidEvent("resume counter overflow".to_owned()))?;
            if payload.attempt != expected {
                return Err(StorageError::InvalidEvent(format!(
                    "turn.resumed attempt {} must equal {}",
                    payload.attempt, expected
                )));
            }
            conn.execute(
                "INSERT INTO turn_resumes
                 (seq, bot_id, thread_id, trigger_message_id, attempt, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    trigger_message_id.as_str(),
                    i64::from(payload.attempt),
                    created_i64
                ],
            )?;
        }
        ParsedPayload::ToolCallStarted(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let (call_id, turn_id, reply_message_id) = payload.parse_ids()?;
            if payload.attempt != 1 {
                return Err(StorageError::InvalidEvent(format!(
                    "tool.call.started attempt must be 1 in M2, got {}",
                    payload.attempt
                )));
            }
            if payload.idempotency_key.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "tool.call.started idempotency_key must not be empty".to_owned(),
                ));
            }
            if payload.tool_name.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "tool.call.started tool_name must not be empty".to_owned(),
                ));
            }
            if read_only {
                return Ok(());
            }
            let turn: Option<(Option<i64>, Option<i64>)> = conn
                .query_row(
                    "SELECT responded_seq, failed_seq FROM turns
                     WHERE thread_id = ?1 AND turn_id = ?2 AND reply_message_id = ?3",
                    params![
                        thread_id.as_str(),
                        turn_id.as_str(),
                        reply_message_id.as_str()
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (responded_seq, failed_seq) = turn.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "tool.call.started references unknown turn {turn_id} / reply {reply_message_id} in thread {thread_id}"
                ))
            })?;
            if responded_seq.is_none() || failed_seq.is_some() {
                return Err(StorageError::Conflict(format!(
                    "tool.call.started turn {turn_id} must be responded and not failed"
                )));
            }
            let existing_call: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM tool_calls WHERE call_id = ?1",
                    params![call_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing_call.is_some() {
                return Err(StorageError::Conflict(format!(
                    "tool call {call_id} already exists"
                )));
            }
            let existing_key: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM tool_calls WHERE bot_id = ?1 AND idempotency_key = ?2",
                    params![bot_id.as_str(), payload.idempotency_key],
                    |row| row.get(0),
                )
                .optional()?;
            if existing_key.is_some() {
                return Err(StorageError::Conflict(format!(
                    "idempotency key {:?} already exists for bot {bot_id}",
                    payload.idempotency_key
                )));
            }
            let input_json = serde_json::to_string(&payload.input)?;
            conn.execute(
                "INSERT INTO tool_calls
                 (call_id, bot_id, thread_id, turn_id, reply_message_id, provider_call_id,
                  tool_name, input_json, idempotency_key, status, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'started', ?10)",
                params![
                    call_id.as_str(),
                    bot_id.as_str(),
                    thread_id.as_str(),
                    turn_id.as_str(),
                    reply_message_id.as_str(),
                    payload.provider_call_id,
                    payload.tool_name,
                    input_json,
                    payload.idempotency_key,
                    created_i64
                ],
            )?;
        }
        ParsedPayload::ToolCallCompleted(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let call_id = payload::parse_tool_call_id(&payload.call_id)?;
            let error = payload.error.map(ErrorPayload::into_domain).transpose()?;
            match payload.status {
                payload::ToolCompletedStatusPayload::Ok => {
                    if error.is_some() {
                        return Err(StorageError::InvalidEvent(
                            "tool.call.completed status ok must have error null".to_owned(),
                        ));
                    }
                }
                payload::ToolCompletedStatusPayload::Error => {
                    if error.is_none() {
                        return Err(StorageError::InvalidEvent(
                            "tool.call.completed status error requires error details".to_owned(),
                        ));
                    }
                }
            }
            if read_only {
                return Ok(());
            }
            let row: Option<(String, String)> = conn
                .query_row(
                    "SELECT thread_id, status FROM tool_calls WHERE call_id = ?1",
                    params![call_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (row_thread, status) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!("tool call {call_id} does not exist"))
            })?;
            if row_thread != thread_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "tool call {call_id} belongs to another thread"
                )));
            }
            if status != "started" {
                return Err(StorageError::Conflict(format!(
                    "tool call {call_id} already has terminal status {status}"
                )));
            }
            let result_json = payload
                .result
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let error_json = error
                .as_ref()
                .map(|error| serde_json::to_string(&ErrorPayload::from_domain(error)))
                .transpose()?;
            let status_str = match payload.status {
                payload::ToolCompletedStatusPayload::Ok => "completed",
                payload::ToolCompletedStatusPayload::Error => "completed",
            };
            conn.execute(
                "UPDATE tool_calls
                 SET status = ?1, result_json = ?2, error_json = ?3, finished_at = ?4
                 WHERE call_id = ?5 AND status = 'started'",
                params![
                    status_str,
                    result_json,
                    error_json,
                    created_i64,
                    call_id.as_str()
                ],
            )?;
        }
        ParsedPayload::ToolCallFailed(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let call_id = payload::parse_tool_call_id(&payload.call_id)?;
            let error = payload.error.into_domain()?;
            if read_only {
                return Ok(());
            }
            let row: Option<(String, String)> = conn
                .query_row(
                    "SELECT thread_id, status FROM tool_calls WHERE call_id = ?1",
                    params![call_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (row_thread, status) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!("tool call {call_id} does not exist"))
            })?;
            if row_thread != thread_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "tool call {call_id} belongs to another thread"
                )));
            }
            if status != "started" {
                return Err(StorageError::Conflict(format!(
                    "tool call {call_id} already has terminal status {status}"
                )));
            }
            let error_json = serde_json::to_string(&ErrorPayload::from_domain(&error))?;
            conn.execute(
                "UPDATE tool_calls
                 SET status = 'failed', error_json = ?1, finished_at = ?2
                 WHERE call_id = ?3 AND status = 'started'",
                params![error_json, created_i64, call_id.as_str()],
            )?;
        }
        ParsedPayload::JobStarted(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let job_id = payload::parse_tool_call_id(&payload.job_id)?;
            let call_id = payload::parse_tool_call_id(&payload.call_id)?;
            if job_id != call_id {
                return Err(StorageError::InvalidEvent(
                    "job.started job_id must equal call_id in M2".to_owned(),
                ));
            }
            let turn_id = payload::parse_turn_id(&payload.turn_id)?;
            let reply_message_id = payload::parse_message_id(&payload.reply_message_id)?;
            let notification_id = payload
                .notification_id
                .as_deref()
                .map(payload::parse_message_id)
                .transpose()?;
            let child_thread_id = payload
                .child_thread_id
                .as_deref()
                .map(payload::parse_thread_id)
                .transpose()?;
            if payload.tool_name.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "job.started tool_name must not be empty".to_owned(),
                ));
            }
            if payload.background && notification_id.is_none() {
                return Err(StorageError::InvalidEvent(
                    "job.started background=true requires notification_id".to_owned(),
                ));
            }
            if !payload.background && notification_id.is_some() {
                return Err(StorageError::InvalidEvent(
                    "job.started foreground Job must carry notification_id null".to_owned(),
                ));
            }
            if read_only {
                return Ok(());
            }
            let call: Option<(String, String)> = conn
                .query_row(
                    "SELECT thread_id, tool_name FROM tool_calls WHERE call_id = ?1",
                    params![call_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (call_thread, call_tool_name) = call.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "job.started references unknown tool call {call_id}"
                ))
            })?;
            if call_thread != thread_id.as_str() || call_tool_name != payload.tool_name {
                return Err(StorageError::InvalidEvent(format!(
                    "job.started call {call_id} does not match thread/tool_name"
                )));
            }
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM background_jobs WHERE job_id = ?1",
                    params![job_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                return Err(StorageError::Conflict(format!(
                    "job {job_id} already exists"
                )));
            }
            let input_json = serde_json::to_string(&payload.input)?;
            let notification_state = if notification_id.is_some() {
                NotificationState::Pending
            } else {
                NotificationState::None
            };
            conn.execute(
                "INSERT INTO background_jobs
                 (job_id, bot_id, thread_id, call_id, turn_id, reply_message_id, job_started_seq,
                  tool_name, job_type, description, input_json, child_thread_id, status,
                  background, notification_id, notification_state, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'running', ?13, ?14, ?15, ?16)",
                params![
                    job_id.as_str(),
                    bot_id.as_str(),
                    thread_id.as_str(),
                    call_id.as_str(),
                    turn_id.as_str(),
                    reply_message_id.as_str(),
                    seq_i64,
                    payload.tool_name,
                    payload.job_type.into_domain().as_str(),
                    payload.description,
                    input_json,
                    child_thread_id.as_ref().map(ThreadId::as_str),
                    i64::from(payload.background),
                    notification_id.as_ref().map(MessageId::as_str),
                    notification_state.as_str(),
                    created_i64
                ],
            )?;
        }
        ParsedPayload::JobBackgrounded(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let job_id = payload::parse_tool_call_id(&payload.job_id)?;
            let notification_id = payload::parse_message_id(&payload.notification_id)?;
            if read_only {
                return Ok(());
            }
            let row: Option<(String, String, i64, Option<String>)> = conn
                .query_row(
                    "SELECT thread_id, status, background, notification_id
                     FROM background_jobs WHERE job_id = ?1",
                    params![job_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let (row_thread, status, background, existing_notification) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!("job {job_id} does not exist"))
            })?;
            if row_thread != thread_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "job {job_id} belongs to another thread"
                )));
            }
            if status != "running" || background != 0 || existing_notification.is_some() {
                return Err(StorageError::Conflict(format!(
                    "job {job_id} is not a running foreground Job awaiting background conversion"
                )));
            }
            let duplicate: Option<String> = conn
                .query_row(
                    "SELECT job_id FROM background_jobs WHERE notification_id = ?1",
                    params![notification_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if duplicate.is_some() {
                return Err(StorageError::Conflict(format!(
                    "notification_id {notification_id} is already assigned"
                )));
            }
            conn.execute(
                "UPDATE background_jobs
                 SET background = 1, notification_id = ?1, notification_state = 'pending'
                 WHERE job_id = ?2 AND status = 'running' AND background = 0
                   AND notification_id IS NULL",
                params![notification_id.as_str(), job_id.as_str()],
            )?;
        }
        ParsedPayload::JobCompleted(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let job_id = payload::parse_tool_call_id(&payload.job_id)?;
            let status = payload.status.clone().into_domain();
            let error = payload.error.map(ErrorPayload::into_domain).transpose()?;
            match status {
                JobStatus::Completed => {
                    if payload.result.is_none() || payload.result == Some(Value::Null) {
                        return Err(StorageError::InvalidEvent(
                            "job.completed completed status requires non-null result".to_owned(),
                        ));
                    }
                    if error.is_some() {
                        return Err(StorageError::InvalidEvent(
                            "job.completed completed status must have error null".to_owned(),
                        ));
                    }
                }
                JobStatus::Error => {
                    if error.is_none() {
                        return Err(StorageError::InvalidEvent(
                            "job.completed error status requires error details".to_owned(),
                        ));
                    }
                }
                JobStatus::Cancelled => {}
                JobStatus::Running => {
                    return Err(StorageError::InvalidEvent(
                        "job.completed cannot use running status".to_owned(),
                    ));
                }
            }
            if read_only {
                return Ok(());
            }
            let row: Option<(String, String, Option<String>, String)> = conn
                .query_row(
                    "SELECT thread_id, status, notification_id, notification_state
                     FROM background_jobs WHERE job_id = ?1",
                    params![job_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let (row_thread, row_status, notification_id, notification_state) =
                row.ok_or_else(|| {
                    StorageError::InvalidEvent(format!("job {job_id} does not exist"))
                })?;
            if row_thread != thread_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "job {job_id} belongs to another thread"
                )));
            }
            if row_status != "running" {
                return Err(StorageError::Conflict(format!(
                    "job {job_id} already has terminal status {row_status}"
                )));
            }
            let suppressed = payload.notification_suppressed_by_wait.unwrap_or(false);
            let next_notification_state = if suppressed && notification_id.is_some() {
                NotificationState::ConsumedByWait
            } else {
                NotificationState::parse(&notification_state).map_err(StorageError::InvalidEvent)?
            };
            let result_json = payload
                .result
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let output_json = payload
                .output
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let error_json = error
                .as_ref()
                .map(|error| serde_json::to_string(&ErrorPayload::from_domain(error)))
                .transpose()?;
            let timeout_i64 = payload.timeout.map(i64::from);
            conn.execute(
                "UPDATE background_jobs
                 SET status = ?1, result_json = ?2, output_json = ?3, error_json = ?4,
                     timeout = ?5, completed_at = ?6, notification_state = ?7
                 WHERE job_id = ?8 AND status = 'running'",
                params![
                    status.as_str(),
                    result_json,
                    output_json,
                    error_json,
                    timeout_i64,
                    created_i64,
                    next_notification_state.as_str(),
                    job_id.as_str()
                ],
            )?;
            conn.execute(
                "INSERT INTO job_completion_meta (job_id, completed_seq) VALUES (?1, ?2)",
                params![job_id.as_str(), seq_i64],
            )?;
        }
        ParsedPayload::JobWaitConsumed(payload) => {
            let job_id = payload::parse_tool_call_id(&payload.job_id)?;
            let notification_id = payload
                .notification_id
                .as_deref()
                .map(payload::parse_message_id)
                .transpose()?;
            if payload.wait_call_ids.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "job.wait_consumed requires at least one wait call id".to_owned(),
                ));
            }
            let mut seen = HashSet::new();
            for call_id in &payload.wait_call_ids {
                let parsed = payload::parse_tool_call_id(call_id)?;
                if !seen.insert(parsed) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate wait call id {call_id} in job.wait_consumed"
                    )));
                }
            }
            if read_only {
                return Ok(());
            }
            let row: Option<(String, String, Option<String>, String)> = conn
                .query_row(
                    "SELECT thread_id, status, notification_id, notification_state
                     FROM background_jobs WHERE job_id = ?1",
                    params![job_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let (row_thread, status, row_notification, state) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!("job {job_id} does not exist"))
            })?;
            if let Some(thread_id) = thread_id
                && thread_id.as_str() != row_thread
            {
                return Err(StorageError::InvalidEvent(format!(
                    "job.wait_consumed thread {thread_id} does not own job {job_id}"
                )));
            }
            if status == "running" {
                return Err(StorageError::InvalidEvent(format!(
                    "job.wait_consumed requires terminal job {job_id}"
                )));
            }
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM job_wait_consumed WHERE job_id = ?1",
                    params![job_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                // Replay idempotency: duplicate job.wait_consumed never re-transitions state.
                return Ok(());
            }
            let current = NotificationState::parse(&state).map_err(StorageError::InvalidEvent)?;
            if !matches!(
                current,
                NotificationState::Pending | NotificationState::Admitted
            ) {
                return Err(StorageError::InvalidEvent(format!(
                    "job.wait_consumed requires pending/admitted notification, found {}",
                    current.as_str()
                )));
            }
            if row_notification.as_deref() != notification_id.as_ref().map(MessageId::as_str) {
                return Err(StorageError::InvalidEvent(
                    "job.wait_consumed notification_id does not match job ledger".to_owned(),
                ));
            }
            let wait_json = serde_json::to_string(&payload.wait_call_ids)?;
            conn.execute(
                "INSERT INTO job_wait_consumed (job_id, seq, wait_call_ids_json, notification_id)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    job_id.as_str(),
                    seq_i64,
                    wait_json,
                    notification_id.as_ref().map(MessageId::as_str)
                ],
            )?;
            conn.execute(
                "UPDATE background_jobs SET notification_state = 'consumed_by_wait'
                 WHERE job_id = ?1 AND notification_state IN ('pending', 'admitted')",
                params![job_id.as_str()],
            )?;
        }
        ParsedPayload::BotDeleted(payload) => {
            require_no_thread(thread_id, kind)?;
            let (status, _, _) = load_bot_status(conn, bot_id)?;
            if status != "active" {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} is already deleted"
                )));
            }
            let _ = payload.reason;
            conn.execute(
                "UPDATE bots SET status = 'deleted' WHERE id = ?1 AND status = 'active'",
                params![bot_id.as_str()],
            )?;
        }
        ParsedPayload::ThreadTerminated(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            apply_thread_tombstone(conn, thread_id, bot_id, &payload, true, created_i64)?;
        }
        ParsedPayload::ThreadDeleted(payload) => {
            let thread_id = require_thread_id(thread_id, kind)?;
            // thread.deleted is allowed on active/terminated Threads, including
            // after bot.deleted in the same transaction.
            let (owner, _, _, _) = load_thread_meta(conn, thread_id)?;
            if &owner != bot_id {
                return Err(StorageError::InvalidEvent(format!(
                    "event bot {bot_id} does not own thread {thread_id}"
                )));
            }
            apply_thread_tombstone(conn, thread_id, bot_id, &payload, false, created_i64)?;
        }
    }
    Ok(())
}

fn parsed_kind(parsed: &ParsedPayload) -> EventKind {
    match parsed {
        ParsedPayload::BotCreated(_) => EventKind::BotCreated,
        ParsedPayload::ThreadCreated(_) => EventKind::ThreadCreated,
        ParsedPayload::ThreadForked(_) => EventKind::ThreadForked,
        ParsedPayload::InboxEnqueued(_) => EventKind::InboxEnqueued,
        ParsedPayload::InboxDelivered(_) => EventKind::InboxDelivered,
        ParsedPayload::InboxCancelled(_) => EventKind::InboxCancelled,
        ParsedPayload::InboxDeliveryChanged(_) => EventKind::InboxDeliveryChanged,
        ParsedPayload::ModelRequested(_) => EventKind::ModelRequested,
        ParsedPayload::ModelResponded(_) => EventKind::ModelResponded,
        ParsedPayload::ModelFailed(_) => EventKind::ModelFailed,
        ParsedPayload::MessageAppended(_) => EventKind::MessageAppended,
        ParsedPayload::StepCheckpointed(_) => EventKind::StepCheckpointed,
        ParsedPayload::ExecutionInterrupted(_) => EventKind::ExecutionInterrupted,
        ParsedPayload::TurnResumed(_) => EventKind::TurnResumed,
        ParsedPayload::ToolCallStarted(_) => EventKind::ToolCallStarted,
        ParsedPayload::ToolCallCompleted(_) => EventKind::ToolCallCompleted,
        ParsedPayload::ToolCallFailed(_) => EventKind::ToolCallFailed,
        ParsedPayload::JobStarted(_) => EventKind::JobStarted,
        ParsedPayload::JobBackgrounded(_) => EventKind::JobBackgrounded,
        ParsedPayload::JobCompleted(_) => EventKind::JobCompleted,
        ParsedPayload::JobWaitConsumed(_) => EventKind::JobWaitConsumed,
        ParsedPayload::BotDeleted(_) => EventKind::BotDeleted,
        ParsedPayload::ThreadTerminated(_) => EventKind::ThreadTerminated,
        ParsedPayload::ThreadDeleted(_) => EventKind::ThreadDeleted,
    }
}

fn validate_thread_forked(
    conn: &Connection,
    seq_i64: i64,
    thread_id: &ThreadId,
    bot_id: &BotId,
    created_i64: i64,
    payload: ThreadForkedPayload,
) -> Result<(), StorageError> {
    let source_thread_id = payload::parse_thread_id(&payload.source_thread_id)?;
    let existing: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM fork_records WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing.is_some() {
        return Err(StorageError::Conflict(format!(
            "thread {thread_id} already has a thread.forked record"
        )));
    }
    let (source_bot, _parent, _priority, _status) = load_thread_meta(conn, &source_thread_id)?;
    if source_bot != *bot_id {
        return Err(StorageError::InvalidEvent(
            "thread.forked source_thread_id belongs to another bot".to_owned(),
        ));
    }
    let (thread_bot, thread_parent, _, _) = load_thread_meta(conn, thread_id)?;
    if thread_bot != *bot_id {
        return Err(StorageError::InvalidEvent(
            "thread.forked thread belongs to another bot".to_owned(),
        ));
    }
    if thread_parent.as_ref() != Some(&source_thread_id) {
        return Err(StorageError::InvalidEvent(
            "thread.forked thread.parent_thread_id must equal source_thread_id".to_owned(),
        ));
    }
    let max_copied: Option<i64> = conn.query_row(
        "SELECT MAX(copied_from_source_seq) FROM event_log
         WHERE thread_id = ?1 AND copied_from_source_thread_id IS NOT NULL",
        params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    let copied_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM event_log
         WHERE thread_id = ?1 AND copied_from_source_thread_id IS NOT NULL",
        params![thread_id.as_str()],
        |row| row.get(0),
    )?;
    let expected_boundary = max_copied.unwrap_or(0);
    if u64_to_i64(payload.boundary.source_seq)? != expected_boundary {
        return Err(StorageError::InvalidEvent(format!(
            "thread.forked boundary.source_seq {} must equal last copied source seq {}",
            payload.boundary.source_seq, expected_boundary
        )));
    }
    if let Some(copied) = &payload.copied {
        if i64::from(copied.event_count) != copied_count {
            return Err(StorageError::InvalidEvent(format!(
                "thread.forked copied.event_count {} does not match copied events {}",
                copied.event_count, copied_count
            )));
        }
        let first: Option<i64> = conn.query_row(
            "SELECT MIN(copied_from_source_seq) FROM event_log
             WHERE thread_id = ?1 AND copied_from_source_thread_id IS NOT NULL",
            params![thread_id.as_str()],
            |row| row.get(0),
        )?;
        let first = first.map(u64_from_i64).transpose()?;
        let last = max_copied.map(u64_from_i64).transpose()?;
        if copied.first_source_seq != first || copied.last_source_seq != last {
            return Err(StorageError::InvalidEvent(
                "thread.forked copied first/last source seq do not match copied events".to_owned(),
            ));
        }
    }
    for job in &payload.referenced_background_jobs {
        let _ = payload::parse_tool_call_id(&job.job_id)?;
        let _ = payload::parse_tool_call_id(&job.call_id)?;
        let _ = match job.job_type {
            payload::JobTypePayload::Shell => agos_domain::JobType::Shell,
            payload::JobTypePayload::Subagent => agos_domain::JobType::Subagent,
        };
        let _ = JobStatus::parse(&job.status).map_err(StorageError::InvalidEvent)?;
        if let Some(child) = job.child_thread_id.as_deref() {
            let _ = payload::parse_thread_id(child)?;
        }
    }
    let payload_json = serde_json::to_string(&payload)?;
    conn.execute(
        "INSERT INTO fork_records
         (thread_id, source_thread_id, source_seq, payload_json, created_seq)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            thread_id.as_str(),
            source_thread_id.as_str(),
            u64_to_i64(payload.boundary.source_seq)?,
            payload_json,
            seq_i64
        ],
    )?;
    conn.execute(
        "INSERT INTO fork_state (thread_id, source_thread_id, source_seq, finalized)
         VALUES (?1, ?2, ?3, 1)
         ON CONFLICT(thread_id) DO UPDATE SET finalized = 1",
        params![
            thread_id.as_str(),
            source_thread_id.as_str(),
            u64_to_i64(payload.boundary.source_seq)?
        ],
    )?;
    let _ = created_i64;
    Ok(())
}

fn apply_thread_tombstone(
    conn: &Connection,
    thread_id: &ThreadId,
    bot_id: &BotId,
    payload: &ThreadTombstonePayload,
    terminate: bool,
    _created_i64: i64,
) -> Result<(), StorageError> {
    let (owner, _parent, _priority, status) = load_thread_meta(conn, thread_id)?;
    if &owner != bot_id {
        return Err(StorageError::InvalidEvent(format!(
            "event bot {bot_id} does not own thread {thread_id}"
        )));
    }
    if terminate {
        if payload.operation != TombstoneOperationPayload::Terminate {
            return Err(StorageError::InvalidEvent(
                "thread.terminated payload operation must be terminate".to_owned(),
            ));
        }
        if status != ThreadStatus::Active {
            return Err(StorageError::Conflict(format!(
                "thread {thread_id} cannot be terminated from status {}",
                status.as_str()
            )));
        }
    } else {
        if payload.operation != TombstoneOperationPayload::Delete {
            return Err(StorageError::InvalidEvent(
                "thread.deleted payload operation must be delete".to_owned(),
            ));
        }
        if status == ThreadStatus::Deleted {
            return Err(StorageError::Conflict(format!(
                "thread {thread_id} is already deleted"
            )));
        }
    }
    match payload.caused_by.kind {
        TombstoneCauseKindPayload::ThreadTerminate => {
            if !terminate {
                return Err(StorageError::InvalidEvent(
                    "thread.deleted cannot use caused_by.kind thread_terminate".to_owned(),
                ));
            }
            if payload.caused_by.bot_id.is_some() {
                return Err(StorageError::InvalidEvent(
                    "thread_terminate caused_by.bot_id must be null".to_owned(),
                ));
            }
            let root = payload.caused_by.root_thread_id.as_deref().ok_or_else(|| {
                StorageError::InvalidEvent(
                    "thread_terminate caused_by.root_thread_id is required".to_owned(),
                )
            })?;
            validate_tombstone_root(conn, bot_id, thread_id, root)?;
        }
        TombstoneCauseKindPayload::ThreadDelete => {
            if terminate {
                return Err(StorageError::InvalidEvent(
                    "thread.terminated cannot use caused_by.kind thread_delete".to_owned(),
                ));
            }
            if payload.caused_by.bot_id.is_some() {
                return Err(StorageError::InvalidEvent(
                    "thread_delete caused_by.bot_id must be null".to_owned(),
                ));
            }
            let root = payload.caused_by.root_thread_id.as_deref().ok_or_else(|| {
                StorageError::InvalidEvent(
                    "thread_delete caused_by.root_thread_id is required".to_owned(),
                )
            })?;
            validate_tombstone_root(conn, bot_id, thread_id, root)?;
        }
        TombstoneCauseKindPayload::BotDelete => {
            if terminate {
                return Err(StorageError::InvalidEvent(
                    "thread.terminated cannot use caused_by.kind bot_delete".to_owned(),
                ));
            }
            if payload.caused_by.root_thread_id.is_some() {
                return Err(StorageError::InvalidEvent(
                    "bot_delete caused_by.root_thread_id must be null".to_owned(),
                ));
            }
            let cause_bot = payload.caused_by.bot_id.as_deref().ok_or_else(|| {
                StorageError::InvalidEvent("bot_delete caused_by.bot_id is required".to_owned())
            })?;
            if cause_bot != bot_id.as_str() {
                return Err(StorageError::InvalidEvent(
                    "bot_delete caused_by.bot_id must equal event bot".to_owned(),
                ));
            }
        }
    }
    if let Some(reason) = &payload.reason {
        let _ = reason;
    }
    let mut seen = HashSet::new();
    for turn in &payload.cancelled_open_turns {
        let parsed = payload::parse_turn_id(turn)?;
        if !seen.insert(parsed) {
            return Err(StorageError::InvalidEvent(format!(
                "duplicate turn_id {turn} in cancelled_open_turns"
            )));
        }
    }
    let next = if terminate {
        ThreadStatus::Terminated
    } else {
        ThreadStatus::Deleted
    };
    conn.execute(
        "UPDATE threads SET status = ?1 WHERE id = ?2",
        params![next.as_str(), thread_id.as_str()],
    )?;
    Ok(())
}

fn validate_tombstone_root(
    conn: &Connection,
    bot_id: &BotId,
    thread_id: &ThreadId,
    root: &str,
) -> Result<(), StorageError> {
    let root_id = payload::parse_thread_id(root)?;
    let (root_bot, root_parent, _, _) = load_thread_meta(conn, &root_id)?;
    if root_bot != *bot_id {
        return Err(StorageError::InvalidEvent(
            "caused_by.root_thread_id belongs to another bot".to_owned(),
        ));
    }
    let mut current = Some(thread_id.clone());
    let mut guard = 0;
    while let Some(id) = current {
        if id == root_id {
            return Ok(());
        }
        guard += 1;
        if guard > 100_000 {
            return Err(StorageError::InvalidEvent(
                "thread parent chain cycle detected".to_owned(),
            ));
        }
        current = load_thread_meta(conn, &id)?.1;
    }
    let _ = root_parent;
    Err(StorageError::InvalidEvent(format!(
        "caused_by.root_thread_id {root_id} is not an ancestor of thread {thread_id}"
    )))
}

pub(crate) fn validate_transaction_invariants(
    conn: &Connection,
    previous_last_seq: u64,
) -> Result<(), StorageError> {
    validate_ownership_invariants(conn)?;
    validate_response_pairing(conn, Some(previous_last_seq))?;
    Ok(())
}

pub(crate) fn validate_global_invariants(conn: &Connection) -> Result<(), StorageError> {
    validate_ownership_invariants(conn)?;
    validate_response_pairing(conn, None)?;
    Ok(())
}

fn validate_ownership_invariants(conn: &Connection) -> Result<(), StorageError> {
    let mut stmt = conn.prepare(
        "SELECT t.id, t.parent_thread_id, t.status, b.status
         FROM threads t JOIN bots b ON b.id = t.bot_id",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    let mut threads: HashMap<String, (Option<String>, ThreadStatus)> = HashMap::new();
    for (id, parent, status, bot_status) in raw {
        let status = ThreadStatus::parse(&status).map_err(StorageError::InvalidEvent)?;
        if bot_status == "deleted" && status != ThreadStatus::Deleted {
            return Err(StorageError::Conflict(format!(
                "thread {id} is still {} under a deleted bot",
                status.as_str()
            )));
        }
        threads.insert(id, (parent, status));
    }
    for (id, (parent, status)) in &threads {
        let Some(parent_id) = parent else {
            continue;
        };
        let Some((_, parent_status)) = threads.get(parent_id) else {
            return Err(StorageError::InvalidEvent(format!(
                "thread {id} references missing parent {parent_id}"
            )));
        };
        match parent_status {
            ThreadStatus::Active => {}
            ThreadStatus::Terminated => {
                if *status == ThreadStatus::Active {
                    return Err(StorageError::Conflict(format!(
                        "thread {id} is active under terminated parent {parent_id}"
                    )));
                }
            }
            ThreadStatus::Deleted => {
                if *status != ThreadStatus::Deleted {
                    return Err(StorageError::Conflict(format!(
                        "thread {id} is not deleted under deleted parent {parent_id}"
                    )));
                }
            }
        }
    }
    // Walk full ancestry to enforce cascading monotonicity.
    for id in threads.keys() {
        let mut current = threads.get(id).and_then(|(p, _)| p.clone());
        let mut guard = 0;
        while let Some(parent_id) = current {
            guard += 1;
            if guard > 100_000 {
                return Err(StorageError::InvalidEvent(
                    "thread parent chain cycle detected".to_owned(),
                ));
            }
            let Some((_, parent_status)) = threads.get(&parent_id) else {
                break;
            };
            let self_status = threads
                .get(id)
                .map(|(_, s)| *s)
                .unwrap_or(ThreadStatus::Active);
            if *parent_status == ThreadStatus::Deleted && self_status != ThreadStatus::Deleted {
                return Err(StorageError::Conflict(format!(
                    "thread {id} is not deleted under deleted ancestor {parent_id}"
                )));
            }
            if *parent_status == ThreadStatus::Terminated && self_status == ThreadStatus::Active {
                return Err(StorageError::Conflict(format!(
                    "thread {id} is active under terminated ancestor {parent_id}"
                )));
            }
            current = threads.get(&parent_id).and_then(|(p, _)| p.clone());
        }
    }
    Ok(())
}

fn validate_response_pairing(
    conn: &Connection,
    after_seq: Option<u64>,
) -> Result<(), StorageError> {
    let after = after_seq.map(u64_to_i64).transpose()?.unwrap_or(0);
    let mut stmt = conn.prepare(
        "SELECT seq, kind, thread_id, payload FROM event_log
         WHERE seq > ?1 AND kind IN ('model.responded', 'message.appended')
         ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![after], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let raw = rows.collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    let mut appended: Vec<(i64, Option<String>, String)> = Vec::new();
    let mut responses: Vec<(i64, Option<String>, String)> = Vec::new();
    for (seq, kind, thread_id, payload) in raw {
        let value: Value = serde_json::from_str(&payload)?;
        match kind.as_str() {
            "model.responded" => {
                let reply = value
                    .get("reply_message_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        StorageError::InvalidEvent(
                            "model.responded payload missing reply_message_id".to_owned(),
                        )
                    })?
                    .to_owned();
                responses.push((seq, thread_id, reply));
            }
            "message.appended" => {
                let id = value
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        StorageError::InvalidEvent("message.appended payload missing id".to_owned())
                    })?
                    .to_owned();
                appended.push((seq, thread_id, id));
            }
            _ => {}
        }
    }
    for (response_seq, response_thread, reply_id) in responses {
        let matches: Vec<_> = appended
            .iter()
            .filter(|(seq, thread, id)| {
                *seq > response_seq && *thread == response_thread && id == &reply_id
            })
            .collect();
        if matches.is_empty() {
            return Err(StorageError::InvalidEvent(format!(
                "corrupt event log: model.responded at seq {response_seq} has no matching reply message.appended after it for reply_message_id {reply_id}"
            )));
        }
        if matches.len() > 1 {
            return Err(StorageError::InvalidEvent(format!(
                "corrupt event log: multiple message.appended events pair with model.responded at seq {response_seq}"
            )));
        }
    }
    Ok(())
}
