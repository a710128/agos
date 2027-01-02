//! Transactional append validation and projection application.
//!
//! Spec: docs/architecture/persistence.md

use crate::codec;
use crate::error::StorageError;
use crate::json;
use agos_domain::events::{EventPayload, ThreadForkedPayload};
use agos_domain::{
    BotEventBatch, BotId, EventEnvelope, EventKind, JsonValue, MessageId, SegmentId,
    ThreadEventBatch, ThreadId, Timestamp,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;

pub(crate) use crate::projection_events::{apply_bot_event, apply_thread_event};

type SegmentRow = (String, Option<String>, i64, i64);
type ThreadMetaRow = (String, Option<String>, i64, String, Option<String>);
type ChainRow = (SegmentId, String, Option<String>, i64, i64);

pub(crate) fn ts_to_i64(timestamp: Timestamp) -> Result<i64, StorageError> {
    i64::try_from(timestamp.as_unix_millis())
        .map_err(|_| StorageError::InvalidEvent("timestamp out of SQLite range".to_owned()))
}

pub(crate) fn u64_to_i64(value: u64) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|_| StorageError::InvalidEvent(format!("value {value} exceeds SQLite integer")))
}

pub(crate) fn u64_from_i64(value: i64) -> Result<u64, StorageError> {
    u64::try_from(value)
        .map_err(|_| StorageError::InvalidEvent(format!("negative SQLite integer {value}")))
}

pub(crate) fn effective_dedup_key(dedup_key: &str, id: &str) -> String {
    if dedup_key.is_empty() {
        id.to_owned()
    } else {
        dedup_key.to_owned()
    }
}

pub(crate) fn ids_json<T: ToString>(ids: &[T]) -> Result<String, StorageError> {
    let values = ids
        .iter()
        .map(|id| JsonValue::String(id.to_string()))
        .collect();
    json::to_string(&JsonValue::Array(values))
}

pub(crate) fn load_segment(
    conn: &Connection,
    segment_id: &SegmentId,
) -> Result<Option<SegmentRow>, StorageError> {
    let row: Option<SegmentRow> = conn
        .query_row(
            "SELECT owner_thread_id, parent_segment_id, first_seq, last_seq
             FROM history_segments WHERE segment_id = ?1",
            params![segment_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    Ok(row)
}

pub(crate) fn is_fork_init_segment(
    conn: &Connection,
    thread_id: &ThreadId,
    segment_id: Option<&SegmentId>,
) -> Result<bool, StorageError> {
    let Some(segment_id) = segment_id else {
        return Ok(false);
    };
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM forks WHERE thread_id = ?1 AND init_segment_id = ?2",
            params![thread_id.as_str(), segment_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

pub(crate) struct ThreadMeta {
    pub(crate) bot_id: BotId,
    pub(crate) parent: Option<ThreadId>,
    pub(crate) priority: u8,
    pub(crate) status: String,
    pub(crate) head: Option<SegmentId>,
}

pub(crate) fn load_thread_meta(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<ThreadMeta>, StorageError> {
    let row: Option<ThreadMetaRow> = conn
        .query_row(
            "SELECT bot_id, parent_thread_id, priority, status, head_segment_id
             FROM threads WHERE id = ?1",
            params![thread_id.as_str()],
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
    let Some((bot_id, parent, priority, status, head)) = row else {
        return Ok(None);
    };
    let bot_id = BotId::parse(&bot_id)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid stored bot id: {error}")))?;
    let parent = parent
        .map(|value| {
            ThreadId::parse(&value).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid parent thread: {error}"))
            })
        })
        .transpose()?;
    let head = head
        .map(|value| {
            SegmentId::parse(&value).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid head segment: {error}"))
            })
        })
        .transpose()?;
    let priority = u8::try_from(priority)
        .map_err(|_| StorageError::InvalidEvent("invalid thread priority".to_owned()))?;
    Ok(Some(ThreadMeta {
        bot_id,
        parent,
        priority,
        status,
        head,
    }))
}

pub(crate) fn load_bot_meta(
    conn: &Connection,
    bot_id: &BotId,
) -> Result<Option<(u8, String)>, StorageError> {
    let row: Option<(i64, String)> = conn
        .query_row(
            "SELECT priority, status FROM bots WHERE id = ?1",
            params![bot_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(priority, status)| {
        let priority = u8::try_from(priority)
            .map_err(|_| StorageError::InvalidEvent("invalid stored bot priority".to_owned()))?;
        Ok((priority, status))
    })
    .transpose()
}

pub(crate) fn ensure_bot_active(conn: &Connection, bot_id: &BotId) -> Result<u8, StorageError> {
    let (priority, status) =
        load_bot_meta(conn, bot_id)?.ok_or_else(|| StorageError::NotFound {
            entity: "bot",
            id: bot_id.to_string(),
        })?;
    if status != "active" {
        return Err(StorageError::Conflict(format!("bot {bot_id} is deleted")));
    }
    Ok(priority)
}

pub(crate) fn ensure_thread_writable(
    conn: &Connection,
    thread_id: &ThreadId,
    bot_id: &BotId,
    kind: EventKind,
) -> Result<ThreadMeta, StorageError> {
    let meta = load_thread_meta(conn, thread_id)?.ok_or_else(|| StorageError::NotFound {
        entity: "thread",
        id: thread_id.to_string(),
    })?;
    if &meta.bot_id != bot_id {
        return Err(StorageError::InvalidEvent(format!(
            "event bot {bot_id} does not own thread {thread_id}"
        )));
    }
    if meta.status == "deleted" {
        return Err(StorageError::Conflict(format!(
            "thread {thread_id} is deleted; {} cannot be appended",
            kind.as_str()
        )));
    }
    if meta.status == "terminated" && kind != EventKind::ThreadDeleted {
        return Err(StorageError::Conflict(format!(
            "thread {thread_id} is terminated; {} cannot be appended",
            kind.as_str()
        )));
    }
    if meta.status == "terminated" {
        // allowed only for ThreadDeleted; fall through to bot status check
    }
    let (_, bot_status) = load_bot_meta(conn, bot_id)?.ok_or_else(|| StorageError::NotFound {
        entity: "bot",
        id: bot_id.to_string(),
    })?;
    if bot_status != "active" && kind != EventKind::ThreadDeleted {
        return Err(StorageError::Conflict(format!(
            "bot {bot_id} is deleted; {} cannot be appended",
            kind.as_str()
        )));
    }
    Ok(meta)
}

/// Read the parent segment chain of a thread starting from its current head,
/// old-to-new. Fail closed on dangling parent / cycle.
pub(crate) fn thread_chain_segments(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<ChainRow>, StorageError> {
    let meta = load_thread_meta(conn, thread_id)?.ok_or_else(|| StorageError::NotFound {
        entity: "thread",
        id: thread_id.to_string(),
    })?;
    let mut chain = Vec::new();
    let mut current = meta.head;
    let mut seen = HashSet::new();
    while let Some(segment_id) = current {
        if !seen.insert(segment_id.clone()) {
            return Err(StorageError::corrupt(
                Some(thread_id),
                Some(segment_id.as_str()),
                "cycle in segment parent chain",
            ));
        }
        let row: Option<(String, Option<String>, i64, i64)> = conn
            .query_row(
                "SELECT owner_thread_id, parent_segment_id, first_seq, last_seq
                 FROM history_segments WHERE segment_id = ?1",
                params![segment_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let Some((owner, parent, first_seq, last_seq)) = row else {
            return Err(StorageError::corrupt(
                Some(thread_id),
                Some(segment_id.as_str()),
                "segment referenced by head/parent chain is missing",
            ));
        };
        chain.push((segment_id, owner, parent.clone(), first_seq, last_seq));
        current = match parent {
            Some(raw) => Some(SegmentId::parse(&raw).map_err(|error| {
                StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!("invalid parent segment id in database: {error}"),
                )
            })?),
            None => None,
        };
    }
    chain.reverse();
    Ok(chain)
}

pub(crate) fn ensure_parent_chain_contains(
    conn: &Connection,
    thread_id: &ThreadId,
    parent_id: &str,
) -> Result<bool, StorageError> {
    let chain = thread_chain_segments(conn, thread_id)?;
    Ok(chain.iter().any(|(id, ..)| id.as_str() == parent_id))
}

pub(crate) fn logical_message_exists(
    conn: &Connection,
    thread_id: &ThreadId,
    message_id: &MessageId,
) -> Result<bool, StorageError> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT thread_id, first_seq FROM messages WHERE id = ?1",
            params![message_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((owner, first_seq)) = row else {
        return Ok(false);
    };
    if owner == thread_id.as_str() {
        return Ok(true);
    }
    let chain = thread_chain_segments(conn, thread_id)?;
    Ok(chain
        .iter()
        .any(|(_, segment_owner, _, seg_first, seg_last)| {
            segment_owner == &owner && first_seq >= *seg_first && first_seq <= *seg_last
        }))
}

fn load_chain_for_new_thread_check(
    conn: &Connection,
    source_thread_id: &ThreadId,
) -> Result<Option<Vec<ChainRow>>, StorageError> {
    let meta = load_thread_meta(conn, source_thread_id)?;
    let Some(meta) = meta else {
        return Ok(None);
    };
    if meta.head.is_none() {
        return Ok(Some(Vec::new()));
    }
    Ok(Some(thread_chain_segments(conn, source_thread_id)?))
}

pub(crate) fn append_thread_batch(
    conn: &Connection,
    batch: &ThreadEventBatch,
) -> Result<(), StorageError> {
    batch.validate()?;
    if batch.is_pure_volatile() {
        return Err(StorageError::VolatileBatchNotPersisted);
    }
    let durable: Vec<&EventEnvelope> = batch.durable_events().collect();
    let segment = batch
        .segment
        .as_ref()
        .ok_or(StorageError::VolatileBatchNotPersisted)?;
    let thread_id = &batch.thread_id;
    let bot_id = durable[0].bot_id.clone();
    if durable.iter().any(|event| event.bot_id != bot_id) {
        return Err(StorageError::InvalidEvent(format!(
            "thread batch for {thread_id} mixes multiple bot ids"
        )));
    }
    let fork_indices: Vec<usize> = durable
        .iter()
        .enumerate()
        .filter(|(_, event)| event.kind == EventKind::ThreadForked)
        .map(|(index, _)| index)
        .collect();
    if fork_indices.len() > 1 {
        return Err(StorageError::ForkValidation(format!(
            "thread batch for {thread_id} contains multiple thread.forked events"
        )));
    }
    let fork_init = !fork_indices.is_empty();
    if let Some(segment_row) = load_segment(conn, &segment.segment_id)? {
        let _ = segment_row;
        return Err(StorageError::Conflict(format!(
            "segment {} already exists",
            segment.segment_id
        )));
    }
    let existing_thread = load_thread_meta(conn, thread_id)?;
    let needs_creation = fork_init || existing_thread.is_none();
    if needs_creation {
        if durable[0].kind != EventKind::ThreadCreated {
            return Err(StorageError::InvalidEvent(format!(
                "new thread batch for {thread_id} must begin with thread.created"
            )));
        }
        if durable
            .iter()
            .skip(1)
            .any(|event| event.kind == EventKind::ThreadCreated)
        {
            return Err(StorageError::InvalidEvent(format!(
                "thread batch for {thread_id} contains duplicate thread.created"
            )));
        }
    } else if durable
        .iter()
        .any(|event| event.kind == EventKind::ThreadCreated)
    {
        return Err(StorageError::InvalidEvent(format!(
            "existing thread {thread_id} must not receive thread.created"
        )));
    }
    if fork_init {
        validate_fork_init_batch(
            conn,
            thread_id,
            &bot_id,
            &durable,
            fork_indices[0],
            segment,
            existing_thread.as_ref(),
        )?;
    } else if let Some(meta) = &existing_thread {
        let close_observation_batch = durable.iter().all(|event| {
            matches!(
                &event.payload,
                EventPayload::ThreadHookExecuted(record)
                    if matches!(
                        record.stage,
                        agos_domain::CoreHookStage::TurnSettled
                            | agos_domain::CoreHookStage::ThreadClosed
                    )
            )
        });
        if close_observation_batch {
            if meta.bot_id != bot_id {
                return Err(StorageError::InvalidEvent(format!(
                    "event bot {bot_id} does not own thread {thread_id}"
                )));
            }
        } else {
            ensure_thread_writable(conn, thread_id, &bot_id, durable[0].kind)?;
        }
        let expected = meta.head.as_ref().ok_or_else(|| {
            StorageError::InvalidEvent(format!("existing thread {thread_id} has no head segment"))
        })?;
        if segment.parent_segment_id.as_ref() != Some(expected) {
            return Err(StorageError::InvalidEvent(format!(
                "append parent mismatch for thread {thread_id}: expected {expected:?}, found {:?}",
                segment.parent_segment_id
            )));
        }
        if load_segment(conn, expected)?.is_none() {
            return Err(StorageError::corrupt(
                Some(thread_id),
                Some(expected.as_str()),
                "current head segment is missing",
            ));
        }
    } else {
        if segment.parent_segment_id.is_some() {
            return Err(StorageError::InvalidEvent(format!(
                "new thread {thread_id} first durable batch must have parent_segment_id = null"
            )));
        }
        // `thread.created` is the first durable event; validate bot and parent.
        let EventPayload::ThreadCreated(created) = &durable[0].payload else {
            unreachable!("checked event kind is thread.created");
        };
        let _ = ensure_bot_active(conn, &bot_id)?;
        if let Some(parent_id) = &created.parent_thread_id {
            if parent_id == thread_id {
                return Err(StorageError::InvalidEvent(
                    "thread cannot be its own parent".to_owned(),
                ));
            }
            let parent =
                load_thread_meta(conn, parent_id)?.ok_or_else(|| StorageError::NotFound {
                    entity: "thread",
                    id: parent_id.to_string(),
                })?;
            if parent.bot_id != bot_id {
                return Err(StorageError::InvalidEvent(format!(
                    "parent thread {parent_id} belongs to another bot"
                )));
            }
            let _ = parent.priority;
        }
    }

    let first_seq = next_seq(conn)?;
    let last_seq = first_seq + durable.len() as u64 - 1;
    conn.execute(
        "INSERT INTO history_segments
         (segment_id, owner_thread_id, parent_segment_id, first_seq, last_seq, created_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?4)",
        params![
            segment.segment_id.as_str(),
            thread_id.as_str(),
            segment.parent_segment_id.as_ref().map(SegmentId::as_str),
            u64_to_i64(first_seq)?,
            u64_to_i64(last_seq)?
        ],
    )?;
    // Advance the thread head within the transaction so same-batch logical
    // lookups (e.g. model.requested referencing a just-delivered message) see
    // the current segment. Rollback restores the previous head on any failure.
    conn.execute(
        "UPDATE threads SET head_segment_id = ?1 WHERE id = ?2",
        params![segment.segment_id.as_str(), thread_id.as_str()],
    )?;
    for (event, seq) in durable.into_iter().zip(first_seq..) {
        let payload_text = codec::encode_payload_text(&event.payload)?;
        conn.execute(
            "INSERT INTO event_log
             (seq, kind, bot_id, thread_id, payload, created_at, segment_id, segment_parent_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                u64_to_i64(seq)?,
                event.kind.as_str(),
                event.bot_id.as_str(),
                thread_id.as_str(),
                payload_text,
                ts_to_i64(event.created_at)?,
                segment.segment_id.as_str(),
                segment.parent_segment_id.as_ref().map(SegmentId::as_str)
            ],
        )?;
        crate::projection_events::apply_thread_event(
            conn,
            seq,
            &event.bot_id,
            thread_id,
            &event.payload,
            event.created_at,
            Some(&segment.segment_id),
            fork_init,
        )?;
    }
    conn.execute(
        "UPDATE threads SET head_segment_id = ?1 WHERE id = ?2",
        params![segment.segment_id.as_str(), thread_id.as_str()],
    )?;
    Ok(())
}

fn validate_fork_init_batch(
    conn: &Connection,
    thread_id: &ThreadId,
    bot_id: &BotId,
    durable: &[&EventEnvelope],
    fork_index: usize,
    segment: &agos_domain::SegmentMeta,
    existing_thread: Option<&ThreadMeta>,
) -> Result<(), StorageError> {
    if existing_thread.is_some() {
        return Err(StorageError::ForkValidation(format!(
            "fork init thread {thread_id} already exists"
        )));
    }
    if fork_index == 0 {
        return Err(StorageError::ForkValidation(
            "thread.forked must follow thread.created in fork init".to_owned(),
        ));
    }
    let EventPayload::ThreadCreated(created) = &durable[0].payload else {
        return Err(StorageError::ForkValidation(
            "fork init first event must be thread.created".to_owned(),
        ));
    };
    let EventPayload::ThreadForked(forked) = &durable[fork_index].payload else {
        unreachable!("indexed event kind is thread.forked");
    };
    let source_thread_id = &forked.source_thread_id;
    if source_thread_id == thread_id {
        return Err(StorageError::ForkValidation(
            "fork source_thread_id must differ from fork thread".to_owned(),
        ));
    }
    if created.parent_thread_id.as_ref() != Some(source_thread_id) {
        return Err(StorageError::ForkValidation(
            "fork thread.created parent_thread_id must equal source_thread_id".to_owned(),
        ));
    }
    let _ = ensure_bot_active(conn, bot_id)?;
    let source = load_thread_meta(conn, source_thread_id)?.ok_or_else(|| {
        StorageError::ForkValidation(format!(
            "fork source thread {source_thread_id} does not exist"
        ))
    })?;
    if &source.bot_id != bot_id {
        return Err(StorageError::ForkValidation(
            "fork source_thread_id belongs to another bot".to_owned(),
        ));
    }
    if segment.parent_segment_id != forked.prefix_head_segment_id {
        return Err(StorageError::ForkValidation(format!(
            "fork init segment.parent_segment_id {:?} must equal prefix_head_segment_id {:?}",
            segment.parent_segment_id, forked.prefix_head_segment_id
        )));
    }
    match &segment.parent_segment_id {
        Some(parent_id) => {
            let row = load_segment(conn, parent_id)?.ok_or_else(|| {
                StorageError::ForkValidation(format!(
                    "fork init parent segment {parent_id} does not exist"
                ))
            })?;
            if row.0 != source_thread_id.as_str() {
                return Err(StorageError::ForkValidation(format!(
                    "fork init parent segment {parent_id} is owned by {}, expected {source_thread_id}",
                    row.0
                )));
            }
            let contains =
                ensure_parent_chain_contains(conn, source_thread_id, parent_id.as_str())?;
            if !contains {
                return Err(StorageError::ForkValidation(format!(
                    "fork init parent segment {parent_id} is not in source thread {source_thread_id} chain"
                )));
            }
        }
        None => {
            let source_chain = load_chain_for_new_thread_check(conn, source_thread_id)?;
            let source_has_segments = source_chain.as_ref().is_some_and(|chain| !chain.is_empty());
            if forked.prefix_head_segment_id.is_some()
                || source_has_segments
                || source.head.is_some()
            {
                return Err(StorageError::ForkValidation(
                    "attempt to write a fork init without parent while source has a head segment"
                        .to_owned(),
                ));
            }
        }
    }
    // Fork init ledger records must stay Thread-scope and limited to inherited
    // ThreadInit plus this fork's ForkInit records; RootTurn/Message and other
    // fork-local stages are never inherited.
    for event in durable.iter().skip(fork_index + 1) {
        if let EventPayload::ThreadHookExecuted(record) = &event.payload {
            if !matches!(record.scope, agos_domain::CoreHookScope::Thread) {
                return Err(StorageError::ForkValidation(
                    "fork init ledger records must use Thread scope".to_owned(),
                ));
            }
            if !matches!(
                record.stage,
                agos_domain::CoreHookStage::ThreadInit | agos_domain::CoreHookStage::ForkInit
            ) {
                return Err(StorageError::ForkValidation(format!(
                    "fork init cannot carry ledger stage {}",
                    record.stage.as_str()
                )));
            }
        }
    }
    // `thread.forked` must appear exactly once; inner events after it are
    // validated by projections.
    let _ = forked;
    Ok(())
}

pub(crate) fn append_bot_batch(
    conn: &Connection,
    batch: &BotEventBatch,
) -> Result<(), StorageError> {
    batch.validate()?;
    let bot_id = &batch.bot_id;
    let first_seq = next_seq(conn)?;
    let mut seq = first_seq;
    for event in &batch.events {
        if !event.kind.is_durable() {
            continue;
        }
        let payload_text = codec::encode_payload_text(&event.payload)?;
        conn.execute(
            "INSERT INTO event_log
             (seq, kind, bot_id, thread_id, payload, created_at, segment_id, segment_parent_id)
             VALUES (?1, ?2, ?3, NULL, ?4, ?5, NULL, NULL)",
            params![
                u64_to_i64(seq)?,
                event.kind.as_str(),
                event.bot_id.as_str(),
                payload_text,
                ts_to_i64(event.created_at)?
            ],
        )?;
        crate::projection_events::apply_bot_event(
            conn,
            seq,
            bot_id,
            &event.payload,
            event.created_at,
        )?;
        seq += 1;
    }
    Ok(())
}

fn next_seq(conn: &Connection) -> Result<u64, StorageError> {
    let max: i64 = conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM event_log", [], |row| {
        row.get(0)
    })?;
    Ok(u64_from_i64(max)? + 1)
}

pub(crate) fn validate_and_insert_fork(
    conn: &Connection,
    seq_i64: i64,
    thread_id: &ThreadId,
    bot_id: &BotId,
    payload: &ThreadForkedPayload,
    segment_id: Option<&SegmentId>,
) -> Result<(), StorageError> {
    let segment_id = segment_id.ok_or_else(|| {
        StorageError::ForkValidation("thread.forked requires a durable segment".to_owned())
    })?;
    let existing: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM forks WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing.is_some() {
        return Err(StorageError::Conflict(format!(
            "thread {thread_id} already has a thread.forked record"
        )));
    }
    let source = load_thread_meta(conn, &payload.source_thread_id)?.ok_or_else(|| {
        StorageError::ForkValidation(format!(
            "fork source thread {} does not exist",
            payload.source_thread_id
        ))
    })?;
    if &source.bot_id != bot_id {
        return Err(StorageError::ForkValidation(
            "thread.forked source_thread_id belongs to another bot".to_owned(),
        ));
    }
    let thread = load_thread_meta(conn, thread_id)?.ok_or_else(|| {
        StorageError::ForkValidation(format!("fork thread {thread_id} does not exist"))
    })?;
    if &thread.bot_id != bot_id {
        return Err(StorageError::ForkValidation(
            "thread.forked thread belongs to another bot".to_owned(),
        ));
    }
    if thread.parent.as_ref() != Some(&payload.source_thread_id) {
        return Err(StorageError::ForkValidation(
            "thread.forked thread.parent_thread_id must equal source_thread_id".to_owned(),
        ));
    }
    let segment = load_segment(conn, segment_id)?.ok_or_else(|| {
        StorageError::ForkValidation(format!("fork init segment {segment_id} does not exist"))
    })?;
    let segment_parent = segment.1;
    if segment_parent.as_deref()
        != payload
            .prefix_head_segment_id
            .as_ref()
            .map(SegmentId::as_str)
    {
        return Err(StorageError::ForkValidation(format!(
            "fork init segment parent {:?} must equal prefix_head_segment_id {:?}",
            segment_parent, payload.prefix_head_segment_id
        )));
    }
    if let Some(prefix_head) = &payload.prefix_head_segment_id {
        let row = load_segment(conn, prefix_head)?.ok_or_else(|| {
            StorageError::ForkValidation(format!(
                "fork prefix head segment {prefix_head} does not exist"
            ))
        })?;
        if row.0 != payload.source_thread_id.as_str() {
            return Err(StorageError::ForkValidation(format!(
                "fork prefix head segment {prefix_head} is owned by {}, expected {}",
                row.0, payload.source_thread_id
            )));
        }
        if !ensure_parent_chain_contains(conn, &payload.source_thread_id, prefix_head.as_str())? {
            return Err(StorageError::ForkValidation(format!(
                "fork prefix head segment {prefix_head} is not in source thread {} chain",
                payload.source_thread_id
            )));
        }
    }
    let payload_json = json::to_string(&codec::encode_payload(&EventPayload::ThreadForked(
        payload.clone(),
    )))?;
    conn.execute(
        "INSERT INTO forks
         (thread_id, source_thread_id, prefix_head_segment_id, init_segment_id,
          payload_json, created_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            thread_id.as_str(),
            payload.source_thread_id.as_str(),
            payload
                .prefix_head_segment_id
                .as_ref()
                .map(SegmentId::as_str),
            segment_id.as_str(),
            payload_json,
            seq_i64
        ],
    )?;
    Ok(())
}
