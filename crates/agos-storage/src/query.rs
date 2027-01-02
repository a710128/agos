//! Query composition over segment chains, recovery snapshots, graph validation,
//! and projection rebuild.
//!
//! Spec: docs/architecture/persistence.md

use crate::codec;
use crate::error::StorageError;
use crate::graph::{rebuild_in_conn, validate_history_graph_conn};
use crate::json;
use crate::projection::thread_chain_segments;
use crate::store::Storage;
use crate::view::{
    BackgroundJobQuery, BackgroundJobRecord, BotRecord, BotStatus, ForkRecord, HistoryGraph,
    JobWaitConsumedRecord, MessageProjection, NotificationState, RebuildReport, RecoveryCheckpoint,
    RecoveryTerminalError, RecoveryTurn, ThreadRecord, ThreadRecoverySnapshot, ThreadStatus,
    ToolCallQuery, ToolCallRecord, ToolCallStatus,
};
use agos_domain::events::EventPayload;
use agos_domain::{
    BotId, Delivery, EventEnvelope, EventKind, HistoryPage, HistoryQuery, HistorySegment,
    HistorySegmentDto, InboxItem, ItemType, JsonValue, LogicalHistory, Message, MessageId,
    SegmentId, TerminalErrorRef, ThreadId, ThreadOrigin, ThreadRestoreInput, Timestamp, ToolCallId,
    TurnId, filter_history,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

fn sql_conv(error: StorageError) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
}

#[derive(Debug, Clone)]
struct ChainSegment {
    id: SegmentId,
    owner: ThreadId,
    parent: Option<SegmentId>,
    first_seq: i64,
    last_seq: i64,
}
pub(crate) fn parse_stored_thread(
    value: &str,
    thread_id: Option<&ThreadId>,
    segment_id: Option<&str>,
) -> Result<ThreadId, StorageError> {
    ThreadId::parse(value).map_err(|error| {
        StorageError::corrupt(
            thread_id,
            segment_id,
            format!("invalid stored thread id: {error}"),
        )
    })
}
fn chain_segments(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<ChainSegment>, StorageError> {
    let rows = thread_chain_segments(conn, thread_id)?;
    let mut segments = Vec::with_capacity(rows.len());
    for (id, owner, parent, first_seq, last_seq) in rows {
        let owner = parse_stored_thread(&owner, Some(thread_id), Some(id.as_str()))?;
        let parent = parent
            .map(|raw| {
                SegmentId::parse(&raw).map_err(|error| {
                    StorageError::corrupt(
                        Some(thread_id),
                        Some(id.as_str()),
                        format!("invalid stored parent segment id: {error}"),
                    )
                })
            })
            .transpose()?;
        segments.push(ChainSegment {
            id,
            owner,
            parent,
            first_seq,
            last_seq,
        });
    }
    Ok(segments)
}
fn corrupt_decode<E: std::fmt::Display>(
    thread_id: &ThreadId,
    segment_id: &SegmentId,
    error: E,
) -> StorageError {
    StorageError::corrupt(
        Some(thread_id),
        Some(segment_id.as_str()),
        format!("failed to decode stored row: {error}"),
    )
}
fn load_segment_events(
    conn: &Connection,
    segment: &ChainSegment,
) -> Result<Vec<EventEnvelope>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT seq, kind, bot_id, thread_id, payload, created_at
         FROM event_log WHERE segment_id = ?1 ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![segment.id.as_str()], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, i64>(5)?,
        ))
    })?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    if raw.is_empty() {
        return Err(StorageError::corrupt(
            Some(&segment.owner),
            Some(segment.id.as_str()),
            "segment has no event_log rows (missing segment content)",
        ));
    }
    let min_seq = raw.iter().map(|row| row.0).min().expect("non-empty");
    let max_seq = raw.iter().map(|row| row.0).max().expect("non-empty");
    let expected_count = segment
        .last_seq
        .checked_sub(segment.first_seq)
        .and_then(|span| span.checked_add(1));
    if min_seq != segment.first_seq
        || max_seq != segment.last_seq
        || expected_count != Some(raw.len() as i64)
    {
        return Err(StorageError::corrupt(
            Some(&segment.owner),
            Some(segment.id.as_str()),
            format!(
                "segment event seq range {min_seq}..{max_seq} ({} rows) does not match history_segments {}..{} ({expected_count:?} rows)",
                raw.len(),
                segment.first_seq,
                segment.last_seq
            ),
        ));
    }
    let mut events = Vec::with_capacity(raw.len());
    for (_, kind, bot_id, thread_id, payload, created_at) in raw {
        let kind = EventKind::parse(&kind)
            .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
        let bot_id = BotId::parse(&bot_id)
            .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
        let thread_id = thread_id
            .ok_or_else(|| {
                StorageError::corrupt(
                    Some(&segment.owner),
                    Some(segment.id.as_str()),
                    "segmented event missing thread_id",
                )
            })
            .and_then(|raw| {
                ThreadId::parse(&raw)
                    .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))
            })?;
        if thread_id != segment.owner {
            return Err(StorageError::corrupt(
                Some(&segment.owner),
                Some(segment.id.as_str()),
                format!("segmented event thread {thread_id} does not match segment owner"),
            ));
        }
        let created_at = u64::try_from(created_at)
            .map(Timestamp::from_unix_millis)
            .map_err(|_| {
                StorageError::corrupt(
                    Some(&segment.owner),
                    Some(segment.id.as_str()),
                    "negative event timestamp",
                )
            })?;
        let payload = codec::decode_payload_text(kind, &payload)
            .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
        if kind.is_volatile() {
            return Err(StorageError::corrupt(
                Some(&segment.owner),
                Some(segment.id.as_str()),
                "volatile event must never be persisted",
            ));
        }
        events.push(EventEnvelope::new(
            bot_id,
            Some(thread_id),
            created_at,
            payload,
        ));
    }
    Ok(events)
}
fn load_segment_messages_with_seq(
    conn: &Connection,
    segment: &ChainSegment,
) -> Result<Vec<(i64, Message)>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT th.seq, m.message_json
         FROM thread_history th
         JOIN messages m ON m.id = th.message_id
         WHERE th.thread_id = ?1 AND th.seq BETWEEN ?2 AND ?3
         ORDER BY th.seq ASC",
    )?;
    let rows = stmt.query_map(
        params![segment.owner.as_str(), segment.first_seq, segment.last_seq],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
    )?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    let mut messages = Vec::with_capacity(raw.len());
    for (seq, message_json) in raw {
        let value = json::parse(&message_json)
            .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
        let message = codec::decode_message(&value)
            .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
        messages.push((seq, message));
    }
    Ok(messages)
}
fn load_segment_dto(
    conn: &Connection,
    segment: &ChainSegment,
) -> Result<HistorySegmentDto, StorageError> {
    let events = load_segment_events(conn, segment)?;
    let messages = load_segment_messages_with_seq(conn, segment)?
        .into_iter()
        .map(|(_, message)| message)
        .collect();
    Ok(HistorySegmentDto {
        segment_id: segment.id.clone(),
        owner_thread_id: segment.owner.clone(),
        parent_segment_id: segment.parent.clone(),
        events,
        messages,
    })
}
fn load_logical_history(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<LogicalHistory, StorageError> {
    let segments = chain_segments(conn, thread_id)?;
    if segments.is_empty() {
        return Err(StorageError::corrupt(
            Some(thread_id),
            None,
            "thread has no head segment",
        ));
    }
    let mut parent: Option<Arc<HistorySegment>> = None;
    for (index, segment) in segments.iter().enumerate() {
        if index == 0 && segment.parent.is_some() {
            return Err(StorageError::corrupt(
                Some(thread_id),
                Some(segment.id.as_str()),
                "chain root has a parent segment",
            ));
        }
        if index > 0 && segment.parent.as_ref() != Some(&segments[index - 1].id) {
            return Err(StorageError::corrupt(
                Some(thread_id),
                Some(segment.id.as_str()),
                "segment parent link does not match chain order",
            ));
        }
        let dto = load_segment_dto(conn, segment)?;
        let arc = Arc::new(HistorySegment::new(
            dto.segment_id,
            dto.owner_thread_id,
            parent,
            dto.events,
            dto.messages,
        ));
        parent = Some(arc);
    }
    Ok(LogicalHistory::from_head(parent))
}

enum ChainAction {
    Error(TerminalErrorRef),
    Message(Message),
}

fn chain_actions(
    conn: &Connection,
    segments: &[ChainSegment],
) -> Result<Vec<ChainAction>, StorageError> {
    let mut actions = Vec::new();
    for segment in segments {
        let mut items: Vec<(i64, ChainAction)> = Vec::new();
        {
            let mut stmt = conn.prepare(
                "SELECT failed_seq, error_json FROM turns
                 WHERE thread_id = ?1 AND failed_seq IS NOT NULL AND error_json IS NOT NULL
                   AND failed_seq BETWEEN ?2 AND ?3
                 ORDER BY failed_seq ASC",
            )?;
            let rows = stmt.query_map(
                params![segment.owner.as_str(), segment.first_seq, segment.last_seq],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )?;
            let mut raw = Vec::new();
            for row in rows {
                raw.push(row?);
            }
            drop(stmt);
            for (seq, error_json) in raw {
                let value = json::parse(&error_json)
                    .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
                let error = codec::decode_error_ref(&value)
                    .map_err(|error| corrupt_decode(&segment.owner, &segment.id, error))?;
                items.push((seq, ChainAction::Error(error)));
            }
        }
        {
            let mut stmt = conn.prepare(
                "SELECT seq, reason FROM execution_interruptions
                 WHERE thread_id = ?1 AND seq BETWEEN ?2 AND ?3
                 ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map(
                params![segment.owner.as_str(), segment.first_seq, segment.last_seq],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )?;
            let mut raw = Vec::new();
            for row in rows {
                raw.push(row?);
            }
            drop(stmt);
            for (seq, reason) in raw {
                items.push((
                    seq,
                    ChainAction::Error(TerminalErrorRef {
                        agos_code: Some("execution_interrupted".to_owned()),
                        message: format!("execution interrupted: {reason}"),
                        retryable: false,
                    }),
                ));
            }
        }
        for (seq, message) in load_segment_messages_with_seq(conn, segment)? {
            items.push((seq, ChainAction::Message(message)));
        }
        items.sort_by_key(|(seq, _)| *seq);
        actions.extend(items.into_iter().map(|(_, action)| action));
    }
    Ok(actions)
}

fn projections_from_actions(actions: &[ChainAction], viewer: &ThreadId) -> Vec<MessageProjection> {
    actions
        .iter()
        .filter_map(|action| match action {
            ChainAction::Message(message) => Some(MessageProjection {
                message: message.with_thread_id(viewer.clone()),
            }),
            ChainAction::Error(_) => None,
        })
        .collect()
}

fn terminal_error_from_actions(actions: &[ChainAction]) -> Option<RecoveryTerminalError> {
    let last_error_index = actions
        .iter()
        .enumerate()
        .rev()
        .find(|(_, action)| matches!(action, ChainAction::Error(_)))
        .map(|(index, _)| index)?;
    let ChainAction::Error(error) = &actions[last_error_index] else {
        unreachable!();
    };
    let target = actions[last_error_index + 1..]
        .iter()
        .find_map(|action| match action {
            ChainAction::Message(message) if message.item_type == Some(ItemType::User) => {
                Some(message.id.clone())
            }
            _ => None,
        });
    Some(RecoveryTerminalError {
        error: error.clone(),
        target_message_id: target,
    })
}

fn owner_segments(segments: &[ChainSegment], thread_id: &ThreadId) -> Vec<ChainSegment> {
    segments
        .iter()
        .filter(|segment| &segment.owner == thread_id)
        .cloned()
        .collect()
}

fn load_bot_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<BotRecord> {
    let id: String = row.get(0)?;
    let name: Option<String> = row.get(1)?;
    let priority: i64 = row.get(2)?;
    let status: String = row.get(3)?;
    let created_at: i64 = row.get(4)?;
    let created_seq: i64 = row.get(5)?;
    let bot_id = BotId::parse(&id).map_err(|error| {
        sql_conv(StorageError::InvalidEvent(format!(
            "invalid bot id: {error}"
        )))
    })?;
    let priority = u8::try_from(priority).map_err(|_| {
        sql_conv(StorageError::InvalidEvent(
            "invalid bot priority".to_owned(),
        ))
    })?;
    let status = match status.as_str() {
        "active" => BotStatus::Active,
        "deleted" => BotStatus::Deleted,
        other => {
            return Err(sql_conv(StorageError::InvalidEvent(format!(
                "invalid bot status {other:?}"
            ))));
        }
    };
    let created_at = u64::try_from(created_at)
        .map(Timestamp::from_unix_millis)
        .map_err(|_| sql_conv(StorageError::InvalidEvent("negative timestamp".to_owned())))?;
    let created_seq = u64::try_from(created_seq)
        .map_err(|_| sql_conv(StorageError::InvalidEvent("negative sequence".to_owned())))?;
    Ok(BotRecord {
        bot_id,
        name,
        priority,
        status,
        created_at,
        created_seq,
        plugins: Vec::new(),
    })
}

fn load_bot_plugins(
    conn: &Connection,
    bot_id: &BotId,
) -> Result<Vec<agos_domain::BotPluginRegistration>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT plugin_id, version_major, version_minor, version_patch, config_json, order_seq
         FROM bot_plugins WHERE bot_id = ?1 ORDER BY order_seq ASC, plugin_id ASC",
    )?;
    let rows = stmt.query_map(params![bot_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, i64>(5)?,
        ))
    })?;
    let mut plugins = Vec::new();
    for row in rows {
        let (plugin_id, major, minor, patch, config_json, order_seq) = row?;
        let plugin_id = agos_domain::PluginId::new(plugin_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid bot_plugins plugin id: {error}"))
        })?;
        let to_u16 = |value: i64, name: &str| -> Result<u16, StorageError> {
            u16::try_from(value)
                .map_err(|_| StorageError::InvalidEvent(format!("invalid bot_plugins {name}")))
        };
        let version = agos_domain::PluginVersion::new(
            to_u16(major, "version_major")?,
            to_u16(minor, "version_minor")?,
            to_u16(patch, "version_patch")?,
        );
        let config = crate::json::parse(&config_json).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid bot_plugins config json: {error}"))
        })?;
        let order_seq = u64::try_from(order_seq)
            .map_err(|_| StorageError::InvalidEvent("invalid bot_plugins order_seq".to_owned()))?;
        let _ = order_seq;
        let registration = agos_domain::BotPluginRegistration::new(plugin_id, version, config);
        registration
            .validate()
            .map_err(StorageError::InvalidEvent)?;
        plugins.push(registration);
    }
    Ok(plugins)
}

fn load_thread_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<ThreadRecord> {
    let id: String = row.get(0)?;
    let bot_id: String = row.get(1)?;
    let title: Option<String> = row.get(2)?;
    let parent: Option<String> = row.get(3)?;
    let priority: i64 = row.get(4)?;
    let origin: String = row.get(5)?;
    let status: String = row.get(6)?;
    let head: Option<String> = row.get(7)?;
    let created_at: i64 = row.get(8)?;
    let created_seq: i64 = row.get(9)?;
    let tombstone_reason: Option<String> = row.get(10)?;
    let created_by_plugin_raw: Option<String> = row.get(11)?;
    let created_by_plugin = created_by_plugin_raw
        .map(|raw| {
            agos_domain::PluginId::new(raw).map_err(|error| {
                sql_conv(StorageError::InvalidEvent(format!(
                    "invalid created_by_plugin: {error}"
                )))
            })
        })
        .transpose()?;
    let thread_id = ThreadId::parse(&id).map_err(|error| {
        sql_conv(StorageError::InvalidEvent(format!(
            "invalid thread id: {error}"
        )))
    })?;
    let bot_id = BotId::parse(&bot_id).map_err(|error| {
        sql_conv(StorageError::InvalidEvent(format!(
            "invalid bot id: {error}"
        )))
    })?;
    let parent_thread_id = parent
        .map(|raw| {
            ThreadId::parse(&raw).map_err(|error| {
                sql_conv(StorageError::InvalidEvent(format!(
                    "invalid parent: {error}"
                )))
            })
        })
        .transpose()?;
    let priority = u8::try_from(priority).map_err(|_| {
        sql_conv(StorageError::InvalidEvent(
            "invalid thread priority".to_owned(),
        ))
    })?;
    let origin = ThreadOrigin::parse(&origin).ok_or_else(|| {
        sql_conv(StorageError::InvalidEvent(format!(
            "invalid thread origin {origin:?}"
        )))
    })?;
    let status = match status.as_str() {
        "active" => ThreadStatus::Active,
        "terminated" => ThreadStatus::Terminated,
        "deleted" => ThreadStatus::Deleted,
        other => {
            return Err(sql_conv(StorageError::InvalidEvent(format!(
                "invalid thread status {other:?}"
            ))));
        }
    };
    let head_segment_id = head
        .map(|raw| {
            SegmentId::parse(&raw).map_err(|error| {
                sql_conv(StorageError::InvalidEvent(format!(
                    "invalid segment id: {error}"
                )))
            })
        })
        .transpose()?;
    let created_at = u64::try_from(created_at)
        .map(Timestamp::from_unix_millis)
        .map_err(|_| sql_conv(StorageError::InvalidEvent("negative timestamp".to_owned())))?;
    let created_seq = u64::try_from(created_seq)
        .map_err(|_| sql_conv(StorageError::InvalidEvent("negative sequence".to_owned())))?;
    Ok(ThreadRecord {
        thread_id,
        bot_id,
        title,
        parent_thread_id,
        priority,
        origin,
        status,
        head_segment_id,
        created_at,
        created_seq,
        tombstone_reason,
        created_by_plugin,
        core_state: agos_domain::CoreThreadState::new(),
        core_ledger: Vec::new(),
    })
}

fn load_thread_core_state(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<agos_domain::CoreThreadState, StorageError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT core_state_json FROM thread_core_state WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Ok(agos_domain::CoreThreadState::new());
    };
    let value = crate::json::parse(&raw).map_err(|error| {
        StorageError::corrupt(
            Some(thread_id),
            None,
            format!("invalid thread_core_state json: {error}"),
        )
    })?;
    crate::codec::decode_core_thread_state_value(&value).map_err(|error| {
        StorageError::corrupt(
            Some(thread_id),
            None,
            format!("invalid thread_core_state record: {error}"),
        )
    })
}

fn load_thread_core_ledger(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<agos_domain::CoreHookExecution>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json
         FROM thread_hook_ledger WHERE thread_id = ?1
         ORDER BY scope_kind ASC, scope_id ASC, owner_kind ASC, owner_id ASC, stage ASC, occurrence ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, i64>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, String>(7)?,
        ))
    })?;
    let mut records = Vec::new();
    for row in rows {
        let (
            scope_kind,
            scope_id,
            owner_kind,
            owner_id,
            stage,
            occurrence,
            outcome,
            block_ids_json,
        ) = row?;
        let scope = match scope_kind.as_str() {
            "thread" if scope_id.is_empty() => agos_domain::CoreHookScope::Thread,
            "root_turn" => agos_domain::CoreHookScope::RootTurn {
                trigger_message_id: MessageId::parse(&scope_id).map_err(|error| {
                    StorageError::corrupt(
                        Some(thread_id),
                        None,
                        format!("invalid ledger root_turn trigger: {error}"),
                    )
                })?,
            },
            "message" => agos_domain::CoreHookScope::Message {
                message_id: MessageId::parse(&scope_id).map_err(|error| {
                    StorageError::corrupt(
                        Some(thread_id),
                        None,
                        format!("invalid ledger message id: {error}"),
                    )
                })?,
            },
            other => {
                return Err(StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!("invalid ledger scope kind {other:?}"),
                ));
            }
        };
        let owner = match owner_kind.as_str() {
            "core" => agos_domain::CoreHookOwner::Core {
                stage: decode_core_stage_for_query(&stage, thread_id)?,
            },
            "plugin" => {
                agos_domain::PluginId::new(owner_id.clone()).map_err(|error| {
                    StorageError::corrupt(
                        Some(thread_id),
                        None,
                        format!("invalid ledger plugin id: {error}"),
                    )
                })?;
                agos_domain::CoreHookOwner::Plugin {
                    plugin_id: owner_id,
                }
            }
            other => {
                return Err(StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!("invalid ledger owner kind {other:?}"),
                ));
            }
        };
        let stage = decode_core_stage_for_query(&stage, thread_id)?;
        let occurrence = u32::try_from(occurrence).map_err(|_| {
            StorageError::corrupt(
                Some(thread_id),
                None,
                "invalid ledger occurrence".to_owned(),
            )
        })?;
        let outcome = match outcome.as_str() {
            "empty" => agos_domain::CoreHookOutcome::Empty,
            "appended" => agos_domain::CoreHookOutcome::Appended,
            "gate_proceed" => agos_domain::CoreHookOutcome::GateProceed,
            "gate_pending" => agos_domain::CoreHookOutcome::GatePending,
            "observed" => agos_domain::CoreHookOutcome::Observed,
            "failed" => agos_domain::CoreHookOutcome::Failed,
            other => {
                return Err(StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!("invalid ledger outcome {other:?}"),
                ));
            }
        };
        let block_value = crate::json::parse(&block_ids_json).map_err(|error| {
            StorageError::corrupt(
                Some(thread_id),
                None,
                format!("invalid ledger block_ids json: {error}"),
            )
        })?;
        let agos_domain::JsonValue::Array(items) = block_value else {
            return Err(StorageError::corrupt(
                Some(thread_id),
                None,
                "ledger block_ids must be an array".to_owned(),
            ));
        };
        let mut block_ids = Vec::new();
        for item in items {
            let agos_domain::JsonValue::String(id) = item else {
                return Err(StorageError::corrupt(
                    Some(thread_id),
                    None,
                    "ledger block_ids entries must be strings".to_owned(),
                ));
            };
            block_ids.push(MessageId::parse(&id).map_err(|error| {
                StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!("invalid ledger block id: {error}"),
                )
            })?);
        }
        let record = agos_domain::CoreHookExecution::new(
            scope, owner, stage, occurrence, outcome, block_ids,
        )
        .map_err(|error| {
            StorageError::corrupt(
                Some(thread_id),
                None,
                format!("invalid ledger record: {error}"),
            )
        })?;
        records.push(record);
    }
    Ok(records)
}

fn validate_thread_core_targets(
    conn: &Connection,
    thread_id: &ThreadId,
    ledger: &[agos_domain::CoreHookExecution],
    state: &agos_domain::CoreThreadState,
) -> Result<(), StorageError> {
    for record in ledger {
        record
            .validate()
            .map_err(|error| StorageError::corrupt(Some(thread_id), None, error))?;
        let target = match &record.scope {
            agos_domain::CoreHookScope::Thread => None,
            agos_domain::CoreHookScope::RootTurn { trigger_message_id } => Some(trigger_message_id),
            agos_domain::CoreHookScope::Message { message_id } => Some(message_id),
        };
        if let Some(target) = target
            && !crate::projection::logical_message_exists(conn, thread_id, target)?
        {
            return Err(StorageError::corrupt(
                Some(thread_id),
                None,
                format!("core ledger scope target {target} is not in thread logical history"),
            ));
        }
        for block_id in &record.block_ids {
            if !crate::projection::logical_message_exists(conn, thread_id, block_id)? {
                return Err(StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!(
                        "core ledger block reference {block_id} is not in thread logical history"
                    ),
                ));
            }
        }
    }
    state
        .validate()
        .map_err(|error| StorageError::corrupt(Some(thread_id), None, error))?;
    for (user_message, context_message) in &state.error_context_attached {
        for target in [user_message, context_message] {
            if !crate::projection::logical_message_exists(conn, thread_id, target)? {
                return Err(StorageError::corrupt(
                    Some(thread_id),
                    None,
                    format!(
                        "core state error_context target {target} is not in thread logical history"
                    ),
                ));
            }
        }
    }
    for trigger in state.restart_recovery.keys() {
        if !crate::projection::logical_message_exists(conn, thread_id, trigger)? {
            return Err(StorageError::corrupt(
                Some(thread_id),
                None,
                format!("core state recovery trigger {trigger} is not in thread logical history"),
            ));
        }
    }
    Ok(())
}

fn decode_core_stage_for_query(
    stage: &str,
    thread_id: &ThreadId,
) -> Result<agos_domain::CoreHookStage, StorageError> {
    match stage {
        "thread_init" => Ok(agos_domain::CoreHookStage::ThreadInit),
        "fork_init" => Ok(agos_domain::CoreHookStage::ForkInit),
        "first_model_request" => Ok(agos_domain::CoreHookStage::FirstModelRequest),
        "restart_recovery" => Ok(agos_domain::CoreHookStage::RestartRecovery),
        "turn_settled" => Ok(agos_domain::CoreHookStage::TurnSettled),
        "thread_closed" => Ok(agos_domain::CoreHookStage::ThreadClosed),
        "inbox_delivered" => Ok(agos_domain::CoreHookStage::InboxDelivered),
        other => Err(StorageError::corrupt(
            Some(thread_id),
            None,
            format!("invalid ledger stage {other:?}"),
        )),
    }
}

fn load_fork_record(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Option<ForkRecord>, StorageError> {
    let row: Option<(String, String, Option<String>, String, i64)> = conn
        .query_row(
            "SELECT thread_id, source_thread_id, prefix_head_segment_id, init_segment_id, created_seq
             FROM forks WHERE thread_id = ?1",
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
    let Some((tid, source, prefix, init, created_seq)) = row else {
        return Ok(None);
    };
    let thread_id = ThreadId::parse(&tid)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid fork thread id: {error}")))?;
    let source_thread_id = ThreadId::parse(&source)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid fork source id: {error}")))?;
    let prefix_head_segment_id = prefix
        .map(|raw| {
            SegmentId::parse(&raw)
                .map_err(|error| StorageError::InvalidEvent(format!("invalid segment id: {error}")))
        })
        .transpose()?;
    let init_segment_id = SegmentId::parse(&init)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid segment id: {error}")))?;
    let created_seq = u64::try_from(created_seq)
        .map_err(|_| StorageError::InvalidEvent("negative sequence".to_owned()))?;
    Ok(Some(ForkRecord {
        thread_id,
        source_thread_id,
        prefix_head_segment_id,
        init_segment_id,
        created_seq,
    }))
}

fn tool_call_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ToolCallRecord> {
    let thread_id: String = row.get(0)?;
    let call_id: String = row.get(1)?;
    let bot_id: String = row.get(2)?;
    let turn_id: Option<String> = row.get(3)?;
    let reply_message_id: Option<String> = row.get(4)?;
    let provider_call_id: Option<String> = row.get(5)?;
    let tool_name: Option<String> = row.get(6)?;
    let input_json: Option<String> = row.get(7)?;
    let idempotency_key: Option<String> = row.get(8)?;
    let status: String = row.get(9)?;
    let result_json: Option<String> = row.get(10)?;
    let error_json: Option<String> = row.get(11)?;
    let started_at: Option<i64> = row.get(12)?;
    let finished_at: Option<i64> = row.get(13)?;
    let history_only: i64 = row.get(14)?;
    let ts = |value: Option<i64>, name: &str| -> rusqlite::Result<Option<Timestamp>> {
        value
            .map(|raw| {
                u64::try_from(raw)
                    .map(Timestamp::from_unix_millis)
                    .map_err(|_| sql_conv(StorageError::InvalidEvent(format!("negative {name}"))))
            })
            .transpose()
    };
    Ok(ToolCallRecord {
        call_id: ToolCallId::parse(&call_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid call id: {error}"
            )))
        })?,
        bot_id: BotId::parse(&bot_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid bot id: {error}"
            )))
        })?,
        thread_id: ThreadId::parse(&thread_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid thread id: {error}"
            )))
        })?,
        turn_id: turn_id
            .map(|raw| {
                TurnId::parse(&raw).map_err(|error| {
                    sql_conv(StorageError::InvalidEvent(format!(
                        "invalid turn id: {error}"
                    )))
                })
            })
            .transpose()?,
        reply_message_id: reply_message_id
            .map(|raw| {
                MessageId::parse(&raw).map_err(|error| {
                    sql_conv(StorageError::InvalidEvent(format!(
                        "invalid message id: {error}"
                    )))
                })
            })
            .transpose()?,
        provider_call_id,
        tool_name,
        input_json,
        idempotency_key,
        status: match status.as_str() {
            "started" => ToolCallStatus::Started,
            "completed" => ToolCallStatus::Completed,
            "failed" => ToolCallStatus::Failed,
            other => {
                return Err(sql_conv(StorageError::InvalidEvent(format!(
                    "invalid tool call status {other:?}"
                ))));
            }
        },
        result_json,
        error_json,
        started_at: ts(started_at, "started_at")?,
        finished_at: ts(finished_at, "finished_at")?,
        history_only: history_only != 0,
    })
}

fn parse_notification_state(raw: &str) -> Result<NotificationState, StorageError> {
    match raw {
        "none" => Ok(NotificationState::None),
        "pending" => Ok(NotificationState::Pending),
        "admitted" => Ok(NotificationState::Admitted),
        "delivered" => Ok(NotificationState::Delivered),
        "cancelled" => Ok(NotificationState::Cancelled),
        "consumed_by_wait" => Ok(NotificationState::ConsumedByWait),
        other => Err(StorageError::InvalidEvent(format!(
            "invalid notification_state {other:?}"
        ))),
    }
}

fn job_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<BackgroundJobRecord> {
    let job_id: String = row.get(0)?;
    let bot_id: String = row.get(1)?;
    let thread_id: String = row.get(2)?;
    let call_id: String = row.get(3)?;
    let turn_id: String = row.get(4)?;
    let reply_message_id: String = row.get(5)?;
    let job_started_seq: i64 = row.get(6)?;
    let tool_name: String = row.get(7)?;
    let job_type: String = row.get(8)?;
    let input_json: String = row.get(9)?;
    let child_thread_id: Option<String> = row.get(10)?;
    let status: String = row.get(11)?;
    let background: i64 = row.get(12)?;
    let notification_id: Option<String> = row.get(13)?;
    let notification_state: String = row.get(14)?;
    let result_json: Option<String> = row.get(15)?;
    let output: Option<String> = row.get(16)?;
    let error_json: Option<String> = row.get(17)?;
    let timeout: Option<i64> = row.get(18)?;
    let started_at: i64 = row.get(19)?;
    let completed_at: Option<i64> = row.get(20)?;
    let ts = |raw: i64, name: &str| -> rusqlite::Result<Timestamp> {
        u64::try_from(raw)
            .map(Timestamp::from_unix_millis)
            .map_err(|_| sql_conv(StorageError::InvalidEvent(format!("negative {name}"))))
    };
    let job_type = match job_type.as_str() {
        "shell" => agos_domain::JobType::Shell,
        "subagent" => agos_domain::JobType::Subagent,
        other => {
            return Err(sql_conv(StorageError::InvalidEvent(format!(
                "invalid job_type {other:?}"
            ))));
        }
    };
    Ok(BackgroundJobRecord {
        job_id: ToolCallId::parse(&job_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid job id: {error}"
            )))
        })?,
        bot_id: BotId::parse(&bot_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid bot id: {error}"
            )))
        })?,
        thread_id: ThreadId::parse(&thread_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid thread id: {error}"
            )))
        })?,
        call_id: ToolCallId::parse(&call_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid call id: {error}"
            )))
        })?,
        turn_id: TurnId::parse(&turn_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid turn id: {error}"
            )))
        })?,
        reply_message_id: MessageId::parse(&reply_message_id).map_err(|error| {
            sql_conv(StorageError::InvalidEvent(format!(
                "invalid message id: {error}"
            )))
        })?,
        job_started_seq: u64::try_from(job_started_seq)
            .map_err(|_| sql_conv(StorageError::InvalidEvent("negative job seq".to_owned())))?,
        tool_name,
        job_type,
        input_json,
        child_thread_id: child_thread_id
            .map(|raw| {
                ThreadId::parse(&raw).map_err(|error| {
                    sql_conv(StorageError::InvalidEvent(format!(
                        "invalid child thread id: {error}"
                    )))
                })
            })
            .transpose()?,
        status: codec::parse_job_status_str(&status).map_err(sql_conv)?,
        background: background != 0,
        notification_id: notification_id
            .map(|raw| {
                MessageId::parse(&raw).map_err(|error| {
                    sql_conv(StorageError::InvalidEvent(format!(
                        "invalid notification id: {error}"
                    )))
                })
            })
            .transpose()?,
        notification_state: parse_notification_state(&notification_state).map_err(sql_conv)?,
        result_json,
        output,
        error_json,
        timeout: timeout.map(|value| value != 0),
        started_at: ts(started_at, "started_at")?,
        completed_at: completed_at
            .map(|raw| ts(raw, "completed_at"))
            .transpose()?,
    })
}

pub(crate) fn tool_calls_query_conn(
    conn: &Connection,
    query: &ToolCallQuery,
) -> Result<Vec<ToolCallRecord>, StorageError> {
    let mut sql = String::from(
        "SELECT thread_id, call_id, bot_id, turn_id, reply_message_id, provider_call_id,
                tool_name, input_json, idempotency_key, status, result_json, error_json,
                started_at, finished_at, history_only
         FROM tool_calls WHERE 1 = 1",
    );
    let mut values: Vec<SqlValue> = Vec::new();
    if let Some(thread_id) = &query.thread_id {
        sql.push_str(" AND thread_id = ?");
        values.push(SqlValue::Text(thread_id.to_string()));
    }
    if let Some(bot_id) = &query.bot_id {
        sql.push_str(" AND bot_id = ?");
        values.push(SqlValue::Text(bot_id.to_string()));
    }
    if let Some(turn_id) = &query.turn_id {
        sql.push_str(" AND turn_id = ?");
        values.push(SqlValue::Text(turn_id.to_string()));
    }
    if let Some(call_id) = &query.call_id {
        sql.push_str(" AND call_id = ?");
        values.push(SqlValue::Text(call_id.to_string()));
    }
    if let Some(status) = query.status {
        sql.push_str(" AND status = ?");
        values.push(SqlValue::Text(
            match status {
                ToolCallStatus::Started => "started",
                ToolCallStatus::Completed => "completed",
                ToolCallStatus::Failed => "failed",
            }
            .to_owned(),
        ));
    }
    if let Some(history_only) = query.history_only {
        sql.push_str(" AND history_only = ?");
        values.push(SqlValue::Integer(i64::from(history_only)));
    }
    sql.push_str(" ORDER BY rowid ASC");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(values.iter()), tool_call_from_row)?;
    let mut records = Vec::new();
    for row in rows {
        records.push(row?);
    }
    Ok(records)
}

pub(crate) fn background_jobs_query_conn(
    conn: &Connection,
    query: &BackgroundJobQuery,
) -> Result<Vec<BackgroundJobRecord>, StorageError> {
    let mut sql = String::from(
        "SELECT job_id, bot_id, thread_id, call_id, turn_id, reply_message_id,
                job_started_seq, tool_name, job_type, input_json, child_thread_id,
                status, background, notification_id, notification_state, result_json,
                output_text, error_json, timeout, started_at, completed_at
         FROM background_jobs WHERE 1 = 1",
    );
    let mut values: Vec<SqlValue> = Vec::new();
    if let Some(thread_id) = &query.thread_id {
        sql.push_str(" AND thread_id = ?");
        values.push(SqlValue::Text(thread_id.to_string()));
    }
    if let Some(bot_id) = &query.bot_id {
        sql.push_str(" AND bot_id = ?");
        values.push(SqlValue::Text(bot_id.to_string()));
    }
    if let Some(job_id) = &query.job_id {
        sql.push_str(" AND job_id = ?");
        values.push(SqlValue::Text(job_id.to_string()));
    }
    if let Some(call_id) = &query.call_id {
        sql.push_str(" AND call_id = ?");
        values.push(SqlValue::Text(call_id.to_string()));
    }
    if let Some(turn_id) = &query.turn_id {
        sql.push_str(" AND turn_id = ?");
        values.push(SqlValue::Text(turn_id.to_string()));
    }
    if let Some(status) = query.status {
        sql.push_str(" AND status = ?");
        values.push(SqlValue::Text(codec::job_status_str(status).to_owned()));
    }
    if let Some(background) = query.background {
        sql.push_str(" AND background = ?");
        values.push(SqlValue::Integer(i64::from(background)));
    }
    if let Some(state) = query.notification_state {
        sql.push_str(" AND notification_state = ?");
        values.push(SqlValue::Text(
            match state {
                NotificationState::None => "none",
                NotificationState::Pending => "pending",
                NotificationState::Admitted => "admitted",
                NotificationState::Delivered => "delivered",
                NotificationState::Cancelled => "cancelled",
                NotificationState::ConsumedByWait => "consumed_by_wait",
            }
            .to_owned(),
        ));
    }
    sql.push_str(" ORDER BY rowid ASC");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(values.iter()), job_from_row)?;
    let mut records = Vec::new();
    for row in rows {
        records.push(row?);
    }
    Ok(records)
}

fn job_wait_consumed_conn(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<JobWaitConsumedRecord>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT job_id, seq, wait_call_ids_json, notification_id
         FROM job_wait_consumed WHERE thread_id = ?1 ORDER BY rowid ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
        ))
    })?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    let mut records = Vec::with_capacity(raw.len());
    for (job_id, seq, wait_json, notification_id) in raw {
        let wait_value = json::parse(&wait_json)?;
        let JsonValue::Array(values) = wait_value else {
            return Err(StorageError::InvalidEvent(
                "wait_call_ids_json must be an array".to_owned(),
            ));
        };
        let mut wait_call_ids = Vec::with_capacity(values.len());
        for value in values {
            let JsonValue::String(raw) = value else {
                return Err(StorageError::InvalidEvent(
                    "wait call id must be a string".to_owned(),
                ));
            };
            wait_call_ids.push(ToolCallId::parse(&raw).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid wait call id: {error}"))
            })?);
        }
        records.push(JobWaitConsumedRecord {
            job_id: ToolCallId::parse(&job_id)
                .map_err(|error| StorageError::InvalidEvent(format!("invalid job id: {error}")))?,
            seq: u64::try_from(seq)
                .map_err(|_| StorageError::InvalidEvent("negative seq".to_owned()))?,
            wait_call_ids,
            notification_id: notification_id
                .map(|raw| {
                    MessageId::parse(&raw).map_err(|error| {
                        StorageError::InvalidEvent(format!("invalid notification id: {error}"))
                    })
                })
                .transpose()?,
        });
    }
    Ok(records)
}

impl Storage {
    /// List all persisted Bots in creation order.
    pub fn list_bots(&self) -> Result<Vec<BotRecord>, StorageError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, priority, status, created_at, created_seq
             FROM bots ORDER BY rowid ASC",
        )?;
        let rows = stmt.query_map([], load_bot_record)?;
        let mut bots = Vec::new();
        for row in rows {
            let mut bot = row?;
            bot.plugins = load_bot_plugins(&conn, &bot.bot_id)?;
            bots.push(bot);
        }
        Ok(bots)
    }

    /// Load one persisted Bot by identifier.
    pub fn get_bot(&self, bot_id: &BotId) -> Result<Option<BotRecord>, StorageError> {
        let conn = self.lock_conn()?;
        let mut bot: Option<BotRecord> = conn
            .query_row(
                "SELECT id, name, priority, status, created_at, created_seq
                 FROM bots WHERE id = ?1",
                params![bot_id.as_str()],
                load_bot_record,
            )
            .optional()?;
        if let Some(bot) = &mut bot {
            bot.plugins = load_bot_plugins(&conn, &bot.bot_id)?;
        }
        Ok(bot)
    }

    /// List active plugin registrations for one Bot in order.
    pub fn list_bot_plugins(
        &self,
        bot_id: &BotId,
    ) -> Result<Vec<agos_domain::BotPluginRegistration>, StorageError> {
        let conn = self.lock_conn()?;
        load_bot_plugins(&conn, bot_id)
    }

    /// Read the core hook execution ledger projection for one Thread.
    pub fn thread_hook_ledger(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<agos_domain::CoreHookExecution>, StorageError> {
        let conn = self.lock_conn()?;
        load_thread_core_ledger(&conn, thread_id)
    }

    /// Read the core-owned structured thread state for one Thread.
    pub fn thread_core_state(
        &self,
        thread_id: &ThreadId,
    ) -> Result<agos_domain::CoreThreadState, StorageError> {
        let conn = self.lock_conn()?;
        load_thread_core_state(&conn, thread_id)
    }

    /// List all persisted Threads in creation order.
    pub fn list_threads(&self) -> Result<Vec<ThreadRecord>, StorageError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, bot_id, title, parent_thread_id, priority, origin, status, head_segment_id,
                    created_at, created_seq, tombstone_reason, created_by_plugin
             FROM threads ORDER BY rowid ASC",
        )?;
        let rows = stmt.query_map([], load_thread_record)?;
        let mut threads = Vec::new();
        for row in rows {
            let mut thread = row?;
            thread.core_state = load_thread_core_state(&conn, &thread.thread_id)?;
            thread.core_ledger = load_thread_core_ledger(&conn, &thread.thread_id)?;
            validate_thread_core_targets(
                &conn,
                &thread.thread_id,
                &thread.core_ledger,
                &thread.core_state,
            )?;
            threads.push(thread);
        }
        Ok(threads)
    }

    /// Load one persisted Thread by identifier.
    pub fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<ThreadRecord>, StorageError> {
        let conn = self.lock_conn()?;
        let mut thread: Option<ThreadRecord> = conn
            .query_row(
                "SELECT id, bot_id, title, parent_thread_id, priority, origin, status, head_segment_id,
                        created_at, created_seq, tombstone_reason, created_by_plugin
                 FROM threads WHERE id = ?1",
                params![thread_id.as_str()],
                load_thread_record,
            )
            .optional()?;
        if let Some(thread) = &mut thread {
            thread.core_state = load_thread_core_state(&conn, &thread.thread_id)?;
            thread.core_ledger = load_thread_core_ledger(&conn, &thread.thread_id)?;
            validate_thread_core_targets(
                &conn,
                &thread.thread_id,
                &thread.core_ledger,
                &thread.core_state,
            )?;
        }
        Ok(thread)
    }

    /// List stored fork records.
    pub fn list_forks(&self) -> Result<Vec<ForkRecord>, StorageError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT thread_id, source_thread_id, prefix_head_segment_id, init_segment_id, created_seq
             FROM forks ORDER BY rowid ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        let mut raw = Vec::new();
        for row in rows {
            raw.push(row?);
        }
        drop(stmt);
        let mut forks = Vec::with_capacity(raw.len());
        for (thread_id, source, prefix, init, created_seq) in raw {
            forks.push(ForkRecord {
                thread_id: ThreadId::parse(&thread_id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid fork thread id: {error}"))
                })?,
                source_thread_id: ThreadId::parse(&source).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid fork source id: {error}"))
                })?,
                prefix_head_segment_id: prefix
                    .map(|raw| {
                        SegmentId::parse(&raw).map_err(|error| {
                            StorageError::InvalidEvent(format!("invalid segment id: {error}"))
                        })
                    })
                    .transpose()?,
                init_segment_id: SegmentId::parse(&init).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid segment id: {error}"))
                })?,
                created_seq: u64::try_from(created_seq)
                    .map_err(|_| StorageError::InvalidEvent("negative seq".to_owned()))?,
            });
        }
        Ok(forks)
    }

    /// Logical history messages in segment-chain order, attributed to `thread_id`.
    pub fn thread_history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, StorageError> {
        let conn = self.lock_conn()?;
        let history = load_logical_history(&conn, thread_id)?;
        Ok(history
            .iter_messages()
            .map(|message| message.with_thread_id(thread_id.clone()))
            .collect())
    }

    /// Filtered logical history page using the domain `filter_history` pure function.
    pub fn thread_history_page(
        &self,
        thread_id: &ThreadId,
        query: &HistoryQuery,
    ) -> Result<HistoryPage, StorageError> {
        let conn = self.lock_conn()?;
        let history = load_logical_history(&conn, thread_id)?;
        let mut page = filter_history(&history, query);
        for message in &mut page.messages {
            if &message.thread_id != thread_id {
                *message = message.with_thread_id(thread_id.clone());
            }
        }
        Ok(page)
    }

    /// Canonical history messages in segment-chain logical order.
    ///
    /// Error context is no longer computed by a parallel projection algorithm;
    /// canonical `ErrorContext` special blocks in the chain are the single truth.
    pub fn message_projections(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<MessageProjection>, StorageError> {
        let conn = self.lock_conn()?;
        let segments = chain_segments(&conn, thread_id)?;
        if segments.is_empty() {
            return Err(StorageError::corrupt(
                Some(thread_id),
                None,
                "thread has no head segment",
            ));
        }
        let actions = chain_actions(&conn, &segments)?;
        Ok(projections_from_actions(&actions, thread_id))
    }

    /// Latest terminal error and next-user target in logical chain order.
    pub fn thread_terminal_error(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<RecoveryTerminalError>, StorageError> {
        let conn = self.lock_conn()?;
        let segments = chain_segments(&conn, thread_id)?;
        if segments.is_empty() {
            return Err(StorageError::corrupt(
                Some(thread_id),
                None,
                "thread has no head segment",
            ));
        }
        let actions = chain_actions(&conn, &segments)?;
        Ok(terminal_error_from_actions(&actions))
    }

    /// Read-only tool call ledger query.
    pub fn tool_calls_query(
        &self,
        query: &ToolCallQuery,
    ) -> Result<Vec<ToolCallRecord>, StorageError> {
        let conn = self.lock_conn()?;
        tool_calls_query_conn(&conn, query)
    }

    /// Read-only background Job ledger query.
    pub fn background_jobs_query(
        &self,
        query: &BackgroundJobQuery,
    ) -> Result<Vec<BackgroundJobRecord>, StorageError> {
        let conn = self.lock_conn()?;
        background_jobs_query_conn(&conn, query)
    }

    /// Read-only `job.wait_consumed` facts for one Thread.
    pub fn job_wait_consumed(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<JobWaitConsumedRecord>, StorageError> {
        let conn = self.lock_conn()?;
        job_wait_consumed_conn(&conn, thread_id)
    }

    /// Read the own-state recovery snapshot for one Thread.
    pub fn thread_recovery_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<ThreadRecoverySnapshot, StorageError> {
        let conn = self.lock_conn()?;
        let thread = conn
            .query_row(
                "SELECT id, bot_id, title, parent_thread_id, priority, origin, status, head_segment_id,
                        created_at, created_seq, tombstone_reason, created_by_plugin
                 FROM threads WHERE id = ?1",
                params![thread_id.as_str()],
                load_thread_record,
            )
            .optional()?
            .ok_or_else(|| StorageError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            })?;
        let fork = load_fork_record(&conn, thread_id)?.map(|record| record.to_restore());
        let segments = chain_segments(&conn, thread_id)?;
        if segments.is_empty() {
            return Err(StorageError::corrupt(
                Some(thread_id),
                None,
                "thread has no head segment",
            ));
        }
        let own_segments = owner_segments(&segments, thread_id);
        let mut events = Vec::new();
        let mut messages = Vec::new();
        for segment in &own_segments {
            events.extend(load_segment_events(&conn, segment)?);
            messages.extend(
                load_segment_messages_with_seq(&conn, segment)?
                    .into_iter()
                    .map(|(_, message)| message),
            );
        }
        let pending_inbox = load_pending_inbox(&conn, thread_id)?;
        let tool_calls = tool_calls_query_conn(
            &conn,
            &ToolCallQuery {
                thread_id: Some(thread_id.clone()),
                history_only: Some(false),
                ..ToolCallQuery::default()
            },
        )?;
        let jobs = background_jobs_query_conn(
            &conn,
            &BackgroundJobQuery {
                thread_id: Some(thread_id.clone()),
                ..BackgroundJobQuery::default()
            },
        )?;
        let job_wait_consumed = job_wait_consumed_conn(&conn, thread_id)?;
        let turns = load_turns(&conn, thread_id)?;
        let checkpoints = load_checkpoints(&conn, thread_id)?;
        let resume_counts = load_resume_counts(&conn, thread_id)?;
        let steer_changed_inbox_ids = load_steer_changed(&conn, thread_id, &own_segments)?;
        let interrupted_suspended = compute_interrupted_suspended(&events);
        let own_actions = chain_actions(&conn, &own_segments)?;
        let terminal_error = terminal_error_from_actions(&own_actions);
        let all_actions = chain_actions(&conn, &segments)?;
        let logical_terminal_error = terminal_error_from_actions(&all_actions);
        let core_state = load_thread_core_state(&conn, thread_id)?;
        let core_ledger = load_thread_core_ledger(&conn, thread_id)?;
        validate_thread_core_targets(&conn, thread_id, &core_ledger, &core_state)?;
        Ok(ThreadRecoverySnapshot {
            bot_id: thread.bot_id,
            thread_id: thread.thread_id,
            title: thread.title,
            parent_thread_id: thread.parent_thread_id,
            priority: thread.priority,
            status: thread.status,
            head_segment_id: thread.head_segment_id,
            fork,
            events,
            messages,
            pending_inbox,
            tool_calls,
            jobs,
            job_wait_consumed,
            turns,
            checkpoints,
            resume_counts,
            terminal_error,
            logical_terminal_error,
            interrupted_suspended,
            steer_changed_inbox_ids,
            created_by_plugin: thread.created_by_plugin,
            core_state,
            core_ledger,
        })
    }

    /// Construct the domain `ThreadRestoreInput` for kernel recovery.
    pub fn thread_restore_input(
        &self,
        thread_id: &ThreadId,
    ) -> Result<ThreadRestoreInput, StorageError> {
        let conn = self.lock_conn()?;
        let thread = conn
            .query_row(
                "SELECT id, bot_id, title, parent_thread_id, priority, origin, status, head_segment_id,
                        created_at, created_seq, tombstone_reason, created_by_plugin
                 FROM threads WHERE id = ?1",
                params![thread_id.as_str()],
                load_thread_record,
            )
            .optional()?
            .ok_or_else(|| StorageError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            })?;
        let fork = load_fork_record(&conn, thread_id)?.map(|record| record.to_restore());
        let core_state = load_thread_core_state(&conn, thread_id)?;
        let core_ledger = load_thread_core_ledger(&conn, thread_id)?;
        validate_thread_core_targets(&conn, thread_id, &core_ledger, &core_state)?;
        Ok(ThreadRestoreInput {
            bot_id: thread.bot_id,
            thread_id: thread.thread_id,
            head_segment_id: thread.head_segment_id,
            fork,
            core_ledger,
            core_state,
        })
    }

    /// Validate the shared history graph; fail closed on any corruption.
    pub fn validate_history_graph(&self) -> Result<(), StorageError> {
        let conn = self.lock_conn()?;
        validate_history_graph_conn(&conn)
    }

    /// Load the shared history graph once in parent-first topological order.
    pub fn load_history_graph(&self) -> Result<HistoryGraph, StorageError> {
        let conn = self.lock_conn()?;
        validate_history_graph_conn(&conn)?;
        let mut stmt = conn.prepare(
            "SELECT segment_id, owner_thread_id, parent_segment_id, first_seq, last_seq
             FROM history_segments",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        let mut raw = Vec::new();
        for row in rows {
            raw.push(row?);
        }
        drop(stmt);
        let mut nodes: BTreeMap<String, (String, Option<String>, i64, i64)> = BTreeMap::new();
        for (id, owner, parent, first, last) in raw {
            nodes.insert(id, (owner, parent, first, last));
        }
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        let mut indegree: HashMap<String, usize> = HashMap::new();
        for (id, (_, parent, first, _)) in &nodes {
            let _ = first;
            indegree.insert(id.clone(), usize::from(parent.is_some()));
            if let Some(parent) = parent {
                children.entry(parent.clone()).or_default().push(id.clone());
            }
        }
        let mut ready: BinaryHeap<Reverse<(i64, String)>> = BinaryHeap::new();
        for (id, (_, parent, first, _)) in &nodes {
            if parent.is_none() {
                ready.push(Reverse((*first, id.clone())));
            }
        }
        let mut segments = Vec::with_capacity(nodes.len());
        let mut processed = 0usize;
        while let Some(Reverse((_, id))) = ready.pop() {
            processed += 1;
            let (owner, parent, first, last) = nodes.get(&id).expect("node exists");
            let owner_id = parse_stored_thread(owner, None, Some(&id))?;
            let parent_id = parent
                .as_ref()
                .map(|raw| {
                    SegmentId::parse(raw).map_err(|error| {
                        StorageError::corrupt(
                            None,
                            Some(&id),
                            format!("invalid parent id: {error}"),
                        )
                    })
                })
                .transpose()?;
            let segment_id = SegmentId::parse(&id).map_err(|error| {
                StorageError::corrupt(None, Some(&id), format!("invalid segment id: {error}"))
            })?;
            let segment = ChainSegment {
                id: segment_id,
                owner: owner_id,
                parent: parent_id,
                first_seq: *first,
                last_seq: *last,
            };
            segments.push(load_segment_dto(&conn, &segment)?);
            if let Some(children) = children.get(&id) {
                for child in children {
                    let entry = indegree.get_mut(child).expect("child indegree");
                    *entry = entry.saturating_sub(1);
                    if *entry == 0 {
                        let first = nodes.get(child).expect("child exists").2;
                        ready.push(Reverse((first, child.clone())));
                    }
                }
            }
        }
        if processed != nodes.len() {
            return Err(StorageError::corrupt(
                None,
                None,
                "cycle in history_segments graph",
            ));
        }
        Ok(HistoryGraph { segments })
    }

    /// Rebuild `history_segments` and every projection from `event_log` alone.
    pub fn rebuild_projections(&self) -> Result<RebuildReport, StorageError> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let report = rebuild_in_conn(&tx)?;
        tx.commit()?;
        Ok(report)
    }
}

fn load_pending_inbox(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<InboxItem>, StorageError> {
    let mut stmt =
        conn.prepare("SELECT item_json FROM inbox_items WHERE thread_id = ?1 ORDER BY rowid ASC")?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| row.get::<_, String>(0))?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    let mut items = Vec::with_capacity(raw.len());
    for item_json in raw {
        let value = json::parse(&item_json)?;
        items.push(codec::decode_inbox_item(&value)?);
    }
    Ok(items)
}

fn load_turns(conn: &Connection, thread_id: &ThreadId) -> Result<Vec<RecoveryTurn>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT turn_id, trigger_message_id, reply_message_id, message_ids_json,
                requested_seq, responded_seq, failed_seq, error_json, checkpointed_seq,
                history_only
         FROM turns WHERE thread_id = ?1
         ORDER BY rowid ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<i64>>(4)?,
            row.get::<_, Option<i64>>(5)?,
            row.get::<_, Option<i64>>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, Option<i64>>(8)?,
            row.get::<_, i64>(9)?,
        ))
    })?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    let mut turns = Vec::with_capacity(raw.len());
    for (
        turn_id,
        trigger_message_id,
        reply_message_id,
        message_ids_json,
        requested,
        responded,
        failed,
        error_json,
        checkpointed,
        history_only,
    ) in raw
    {
        let message_ids = match message_ids_json {
            Some(raw) => decode_message_id_list(&raw)?,
            None => Vec::new(),
        };
        let failed_error = match error_json {
            Some(raw) => {
                let value = json::parse(&raw)?;
                Some(codec::decode_error_ref(&value)?)
            }
            None => None,
        };
        let turn_id = TurnId::parse(&turn_id)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid turn id: {error}")))?;
        let reply_message_id = MessageId::parse(&reply_message_id)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid message id: {error}")))?;
        let trigger_message_id = match trigger_message_id {
            Some(raw) => MessageId::parse(&raw).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid message id: {error}"))
            })?,
            None => reply_message_id.clone(),
        };
        turns.push(RecoveryTurn {
            turn_id,
            trigger_message_id,
            reply_message_id,
            message_ids,
            requested: requested.is_some(),
            responded: responded.is_some(),
            failed: failed.is_some(),
            failed_error,
            checkpointed: checkpointed.is_some(),
            history_only: history_only != 0,
        });
    }
    Ok(turns)
}

fn decode_message_id_list(text: &str) -> Result<Vec<MessageId>, StorageError> {
    let JsonValue::Array(values) = json::parse(text)? else {
        return Err(StorageError::InvalidEvent(
            "message id list must be a JSON array".to_owned(),
        ));
    };
    values
        .into_iter()
        .map(|value| match value {
            JsonValue::String(raw) => MessageId::parse(&raw).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid message id: {error}"))
            }),
            _ => Err(StorageError::InvalidEvent(
                "message id must be a string".to_owned(),
            )),
        })
        .collect()
}

fn load_checkpoints(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<RecoveryCheckpoint>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT turn_id, reply_message_id, consumed_json, history_only
         FROM checkpoints WHERE thread_id = ?1 ORDER BY rowid ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
        ))
    })?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    let mut checkpoints = Vec::with_capacity(raw.len());
    for (turn_id, reply_message_id, consumed_json, history_only) in raw {
        checkpoints.push(RecoveryCheckpoint {
            turn_id: TurnId::parse(&turn_id)
                .map_err(|error| StorageError::InvalidEvent(format!("invalid turn id: {error}")))?,
            reply_message_id: MessageId::parse(&reply_message_id).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid message id: {error}"))
            })?,
            consumed_message_ids: decode_message_id_list(&consumed_json)?,
            history_only: history_only != 0,
        });
    }
    Ok(checkpoints)
}

fn load_resume_counts(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<BTreeMap<MessageId, u32>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT trigger_message_id, COUNT(*) FROM turn_resumes
         WHERE thread_id = ?1 GROUP BY trigger_message_id ORDER BY trigger_message_id",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let mut raw = Vec::new();
    for row in rows {
        raw.push(row?);
    }
    drop(stmt);
    let mut counts = BTreeMap::new();
    for (trigger, count) in raw {
        let trigger = MessageId::parse(&trigger)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid message id: {error}")))?;
        let count = u32::try_from(count)
            .map_err(|_| StorageError::InvalidEvent("resume count overflow".to_owned()))?;
        counts.insert(trigger, count);
    }
    Ok(counts)
}

fn load_steer_changed(
    conn: &Connection,
    thread_id: &ThreadId,
    own_segments: &[ChainSegment],
) -> Result<Vec<MessageId>, StorageError> {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for segment in own_segments {
        let mut stmt = conn.prepare(
            "SELECT payload FROM event_log
             WHERE segment_id = ?1 AND kind = 'inbox.delivery.changed' ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![segment.id.as_str()], |row| row.get::<_, String>(0))?;
        let mut raw = Vec::new();
        for row in rows {
            raw.push(row?);
        }
        drop(stmt);
        for payload in raw {
            let EventPayload::InboxDeliveryChanged(payload) =
                codec::decode_payload_text(EventKind::InboxDeliveryChanged, &payload)?
            else {
                continue;
            };
            if payload.delivery == Delivery::Steer && seen.insert(payload.inbox_id.clone()) {
                let pending: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                        params![payload.inbox_id.as_str(), thread_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                if pending.is_some() {
                    ids.push(payload.inbox_id);
                }
            }
        }
    }
    Ok(ids)
}

fn compute_interrupted_suspended(events: &[EventEnvelope]) -> bool {
    let mut suspended = false;
    for event in events {
        match event.kind {
            EventKind::ExecutionInterrupted => suspended = true,
            EventKind::TurnResumed
            | EventKind::ModelRequested
            | EventKind::StepCheckpointed
            | EventKind::ThreadTerminated
            | EventKind::ThreadDeleted => suspended = false,
            _ => {}
        }
    }
    suspended
}
