//! Projection application for bot and thread events.
//!
//! Spec: docs/architecture/persistence.md

use crate::codec;
use crate::error::StorageError;
use crate::json;
use crate::projection::{
    effective_dedup_key, ensure_bot_active, ensure_thread_writable, ids_json, is_fork_init_segment,
    load_bot_meta, load_thread_meta, logical_message_exists, ts_to_i64, u64_to_i64,
    validate_and_insert_fork,
};
use agos_domain::events::{EventPayload, InboxCancelReason, ToolCompletedStatus};
use agos_domain::{
    BotId, ContentBlock, JobStatus, JsonValue, Message, MessageId, MessageSource, Provenance,
    SegmentId, ThreadId, Timestamp, TurnId, validate_special_message,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;

type TurnModelRow = (Option<i64>, Option<i64>, Option<i64>, String, i64);
type TurnCheckpointRow = (
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    String,
    i64,
);
type JobToolCallRow = (Option<String>, Option<String>, String, String, i64);

pub(crate) fn apply_bot_event(
    conn: &Connection,
    seq: u64,
    bot_id: &BotId,
    payload: &EventPayload,
    created_at: Timestamp,
) -> Result<(), StorageError> {
    let seq_i64 = u64_to_i64(seq)?;
    let created_i64 = ts_to_i64(created_at)?;
    match payload {
        EventPayload::BotCreated(payload) => {
            if load_bot_meta(conn, bot_id)?.is_some() {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} already exists"
                )));
            }
            payload.validate().map_err(StorageError::InvalidEvent)?;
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
            for (index, plugin) in payload.plugins.iter().enumerate() {
                let config_json = json::to_string(&plugin.config)?;
                conn.execute(
                    "INSERT INTO bot_plugins
                     (bot_id, plugin_id, version_major, version_minor, version_patch, config_json, order_seq, registered_seq)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        bot_id.as_str(),
                        plugin.plugin_id.as_str(),
                        i64::from(plugin.version.major),
                        i64::from(plugin.version.minor),
                        i64::from(plugin.version.patch),
                        config_json,
                        u64_to_i64(index as u64)?,
                        seq_i64
                    ],
                )?;
            }
        }
        EventPayload::BotPluginRegistered(payload) => {
            payload.validate().map_err(StorageError::InvalidEvent)?;
            let (_, status) =
                load_bot_meta(conn, bot_id)?.ok_or_else(|| StorageError::NotFound {
                    entity: "bot",
                    id: bot_id.to_string(),
                })?;
            if status != "active" {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} is deleted; plugin cannot be registered"
                )));
            }
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM bot_plugins WHERE bot_id = ?1 AND plugin_id = ?2",
                    params![bot_id.as_str(), payload.plugin_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "plugin {} is already registered for bot {bot_id}",
                    payload.plugin_id
                )));
            }
            let config_json = json::to_string(&payload.config)?;
            conn.execute(
                "INSERT INTO bot_plugins
                 (bot_id, plugin_id, version_major, version_minor, version_patch, config_json, order_seq, registered_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    bot_id.as_str(),
                    payload.plugin_id.as_str(),
                    i64::from(payload.version.major),
                    i64::from(payload.version.minor),
                    i64::from(payload.version.patch),
                    config_json,
                    {
                        let next: i64 = conn.query_row(
                            "SELECT COALESCE(MAX(order_seq), -1) + 1 FROM bot_plugins WHERE bot_id = ?1",
                            params![bot_id.as_str()],
                            |row| row.get(0),
                        )?;
                        next
                    },
                    seq_i64
                ],
            )?;
        }
        EventPayload::BotPluginUnregistered(payload) => {
            let (_, status) =
                load_bot_meta(conn, bot_id)?.ok_or_else(|| StorageError::NotFound {
                    entity: "bot",
                    id: bot_id.to_string(),
                })?;
            if status != "active" {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} is deleted; plugin cannot be unregistered"
                )));
            }
            let changed = conn.execute(
                "DELETE FROM bot_plugins WHERE bot_id = ?1 AND plugin_id = ?2",
                params![bot_id.as_str(), payload.plugin_id.as_str()],
            )?;
            if changed == 0 {
                return Err(StorageError::NotFound {
                    entity: "bot_plugin",
                    id: format!("{}/{}", bot_id, payload.plugin_id),
                });
            }
        }
        EventPayload::BotDeleted(_) => {
            let (_, status) =
                load_bot_meta(conn, bot_id)?.ok_or_else(|| StorageError::NotFound {
                    entity: "bot",
                    id: bot_id.to_string(),
                })?;
            if status != "active" {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} is already deleted"
                )));
            }
            conn.execute(
                "UPDATE bots SET status = 'deleted' WHERE id = ?1",
                params![bot_id.as_str()],
            )?;
        }
        _ => {
            return Err(StorageError::InvalidEvent(format!(
                "{} is not a bot event",
                payload.kind().as_str()
            )));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_thread_event(
    conn: &Connection,
    seq: u64,
    bot_id: &BotId,
    thread_id: &ThreadId,
    payload: &EventPayload,
    created_at: Timestamp,
    segment_id: Option<&SegmentId>,
    in_fork_init_batch: bool,
) -> Result<(), StorageError> {
    let seq_i64 = u64_to_i64(seq)?;
    let created_i64 = ts_to_i64(created_at)?;
    let kind = payload.kind();
    let fork_init_segment =
        in_fork_init_batch || is_fork_init_segment(conn, thread_id, segment_id)?;
    match payload {
        EventPayload::BotCreated(_)
        | EventPayload::BotDeleted(_)
        | EventPayload::BotPluginRegistered(_)
        | EventPayload::BotPluginUnregistered(_) => {
            return Err(StorageError::InvalidEvent(
                "bot events cannot appear in a thread batch".to_owned(),
            ));
        }
        EventPayload::ThreadCreated(payload) => {
            ensure_bot_active(conn, bot_id)?;
            if load_thread_meta(conn, thread_id)?.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already exists"
                )));
            }
            if let Some(parent_id) = &payload.parent_thread_id {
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
                if &parent.bot_id != bot_id {
                    return Err(StorageError::InvalidEvent(format!(
                        "parent thread {parent_id} belongs to another bot"
                    )));
                }
            }
            conn.execute(
                "INSERT INTO threads
                 (id, bot_id, title, parent_thread_id, priority, origin, status, head_segment_id,
                  created_at, created_seq, tombstone_reason, created_by_plugin)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7, ?8, ?9, NULL, ?10)",
                params![
                    thread_id.as_str(),
                    bot_id.as_str(),
                    payload.title,
                    payload.parent_thread_id.as_ref().map(ThreadId::as_str),
                    i64::from(payload.priority),
                    payload.origin.as_str(),
                    segment_id.map(SegmentId::as_str),
                    created_i64,
                    seq_i64,
                    payload.created_by_plugin.as_ref().map(|id| id.as_str())
                ],
            )?;
        }
        EventPayload::ThreadForked(payload) => {
            ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            validate_and_insert_fork(conn, seq_i64, thread_id, bot_id, payload, segment_id)?;
        }
        EventPayload::ThreadHookExecuted(payload) => {
            let meta =
                load_thread_meta(conn, thread_id)?.ok_or_else(|| StorageError::NotFound {
                    entity: "thread",
                    id: thread_id.to_string(),
                })?;
            if &meta.bot_id != bot_id {
                return Err(StorageError::InvalidEvent(format!(
                    "event bot {bot_id} does not own thread {thread_id}"
                )));
            }
            let close_observation = matches!(
                payload.stage,
                agos_domain::CoreHookStage::TurnSettled | agos_domain::CoreHookStage::ThreadClosed
            );
            if !close_observation && (meta.status == "deleted" || meta.status == "terminated") {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} is {}; thread.hook_executed cannot be appended",
                    meta.status
                )));
            }
            let (_, bot_status) =
                load_bot_meta(conn, bot_id)?.ok_or_else(|| StorageError::NotFound {
                    entity: "bot",
                    id: bot_id.to_string(),
                })?;
            if bot_status != "active" && !close_observation {
                return Err(StorageError::Conflict(format!(
                    "bot {bot_id} is deleted; thread.hook_executed cannot be appended"
                )));
            }
            payload.validate().map_err(StorageError::InvalidEvent)?;
            let target = match &payload.scope {
                agos_domain::CoreHookScope::Thread => None,
                agos_domain::CoreHookScope::RootTurn { trigger_message_id } => {
                    Some(trigger_message_id)
                }
                agos_domain::CoreHookScope::Message { message_id } => Some(message_id),
            };
            if let Some(target) = target
                && !logical_message_exists(conn, thread_id, target)?
            {
                return Err(StorageError::InvalidEvent(format!(
                    "thread.hook_executed scope target {target} is not in thread {thread_id} logical history"
                )));
            }
            for block_id in &payload.block_ids {
                if !logical_message_exists(conn, thread_id, block_id)? {
                    return Err(StorageError::InvalidEvent(format!(
                        "thread.hook_executed block reference {block_id} is not in thread {thread_id} logical history"
                    )));
                }
            }
            let (scope_kind, scope_id) = match &payload.scope {
                agos_domain::CoreHookScope::Thread => ("thread", ""),
                agos_domain::CoreHookScope::RootTurn { trigger_message_id } => {
                    ("root_turn", trigger_message_id.as_str())
                }
                agos_domain::CoreHookScope::Message { message_id } => {
                    ("message", message_id.as_str())
                }
            };
            let (owner_kind, owner_id) = match &payload.owner {
                agos_domain::CoreHookOwner::Core { stage } => ("core", stage.as_str()),
                agos_domain::CoreHookOwner::Plugin { plugin_id } => ("plugin", plugin_id.as_str()),
            };
            let block_ids_json = json::to_string(&JsonValue::Array(
                payload
                    .block_ids
                    .iter()
                    .map(|id| JsonValue::String(id.as_str().to_owned()))
                    .collect(),
            ))?;
            conn.execute(
                "INSERT INTO thread_hook_ledger
                 (thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    thread_id.as_str(),
                    scope_kind,
                    scope_id,
                    owner_kind,
                    owner_id,
                    payload.stage.as_str(),
                    i64::from(payload.occurrence),
                    payload.outcome.as_str(),
                    block_ids_json
                ],
            )?;
        }
        EventPayload::ThreadCoreStateUpdated(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            payload
                .state
                .validate()
                .map_err(StorageError::InvalidEvent)?;
            for (user_message, context_message) in &payload.state.error_context_attached {
                for target in [user_message, context_message] {
                    if !logical_message_exists(conn, thread_id, target)? {
                        return Err(StorageError::InvalidEvent(format!(
                            "thread.core_state_updated target {target} is not in thread {thread_id} logical history"
                        )));
                    }
                }
            }
            for trigger in payload.state.restart_recovery.keys() {
                if !logical_message_exists(conn, thread_id, trigger)? {
                    return Err(StorageError::InvalidEvent(format!(
                        "thread.core_state_updated recovery trigger {trigger} is not in thread {thread_id} logical history"
                    )));
                }
            }
            let state_json =
                json::to_string(&codec::encode_core_thread_state_value(&payload.state))?;
            conn.execute(
                "INSERT INTO thread_core_state (thread_id, core_state_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(thread_id) DO UPDATE SET core_state_json = excluded.core_state_json",
                params![thread_id.as_str(), state_json],
            )?;
        }
        EventPayload::ThreadTerminated(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let mut seen = HashSet::new();
            for turn_id in &payload.cancelled_open_turns {
                if !seen.insert(turn_id.clone()) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate turn_id {turn_id} in cancelled_open_turns"
                    )));
                }
            }
            let status = load_thread_meta(conn, thread_id)?
                .map(|meta| meta.status)
                .unwrap_or_default();
            if status != "active" {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} cannot be terminated from status {status}"
                )));
            }
            conn.execute(
                "UPDATE threads SET status = 'terminated', tombstone_reason = ?1 WHERE id = ?2",
                params![payload.reason, thread_id.as_str()],
            )?;
        }
        EventPayload::ThreadDeleted(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let status = load_thread_meta(conn, thread_id)?
                .map(|meta| meta.status)
                .unwrap_or_default();
            if status == "deleted" {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} is already deleted"
                )));
            }
            conn.execute(
                "UPDATE threads SET status = 'deleted', tombstone_reason = ?1 WHERE id = ?2",
                params![payload.reason, thread_id.as_str()],
            )?;
        }
        EventPayload::InboxEnqueued(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let item = &payload.item;
            agos_domain::validate_special_inbox_item(item).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid special block inbox item: {error}"))
            })?;
            let dedup_key = effective_dedup_key(&item.dedup_key, item.id.as_str());
            let id_exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM messages WHERE id = ?1",
                    params![item.id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if id_exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "message {} already exists",
                    item.id
                )));
            }
            let inbox_exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM inbox_items WHERE id = ?1",
                    params![item.id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if inbox_exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "inbox item {} already exists",
                    item.id
                )));
            }
            let pending_dedup: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM inbox_items WHERE thread_id = ?1 AND dedup_key = ?2",
                    params![thread_id.as_str(), dedup_key],
                    |row| row.get(0),
                )
                .optional()?;
            if pending_dedup.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already has pending dedup key {dedup_key}"
                )));
            }
            let message_dedup: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM messages WHERE thread_id = ?1 AND dedup_key = ?2",
                    params![thread_id.as_str(), dedup_key],
                    |row| row.get(0),
                )
                .optional()?;
            if message_dedup.is_some() {
                return Err(StorageError::Conflict(format!(
                    "thread {thread_id} already has delivered dedup key {dedup_key}"
                )));
            }
            let item_json = json::to_string(&codec::encode_inbox_item(item))?;
            conn.execute(
                "INSERT INTO inbox_items
                 (id, thread_id, item_type, delivery, wake, item_json, dedup_key, created_at,
                  enqueue_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    item.id.as_str(),
                    thread_id.as_str(),
                    codec::item_type_str(item.item_type),
                    codec::delivery_str(item.delivery),
                    i64::from(item.wake),
                    item_json,
                    dedup_key,
                    ts_to_i64(item.created_at)?,
                    seq_i64
                ],
            )?;
            if item.wake {
                conn.execute(
                    "INSERT INTO wake_signals (seq, thread_id, created_at) VALUES (?1, ?2, ?3)",
                    params![seq_i64, thread_id.as_str(), created_i64],
                )?;
            }
            update_notification_state(conn, item.id.as_str(), &["pending"], "admitted")?;
        }
        EventPayload::InboxDelivered(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let item_json: Option<String> = conn
                .query_row(
                    "SELECT item_json FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                    params![payload.inbox_id.as_str(), thread_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            let message = &payload.message;
            if item_json.is_none()
                && fork_init_segment
                && payload.item_type == agos_domain::ItemType::Synthetic
                && !message.wake
            {
                // Fork init hints are delivered directly into the init segment
                // without an inbox enqueue row.
                if message.id != payload.inbox_id {
                    return Err(StorageError::InvalidEvent(format!(
                        "inbox.delivered message id {} does not match inbox_id {}",
                        message.id, payload.inbox_id
                    )));
                }
                if &message.thread_id != thread_id {
                    return Err(StorageError::InvalidEvent(format!(
                        "inbox.delivered message thread {} does not match event thread {thread_id}",
                        message.thread_id
                    )));
                }
                if message.item_type != Some(payload.item_type) {
                    return Err(StorageError::InvalidEvent(
                        "inbox.delivered message.item_type does not match item_type".to_owned(),
                    ));
                }
                insert_message_row(conn, message, seq_i64, created_i64)?;
                return Ok(());
            }
            let item_json = item_json.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "pending inbox item {} does not exist in thread {thread_id}",
                    payload.inbox_id
                ))
            })?;
            let pending = codec::decode_inbox_item(&json::parse(&item_json)?)?;
            if pending.item_type != payload.item_type {
                return Err(StorageError::InvalidEvent(format!(
                    "inbox.delivered item_type {:?} does not match pending type {:?}",
                    payload.item_type, pending.item_type
                )));
            }
            let message = &payload.message;
            if message.id != payload.inbox_id {
                return Err(StorageError::InvalidEvent(format!(
                    "inbox.delivered message id {} does not match inbox_id {}",
                    message.id, payload.inbox_id
                )));
            }
            if &message.thread_id != thread_id {
                return Err(StorageError::InvalidEvent(format!(
                    "inbox.delivered message thread {} does not match event thread {thread_id}",
                    message.thread_id
                )));
            }
            if message.item_type != Some(payload.item_type) {
                return Err(StorageError::InvalidEvent(
                    "inbox.delivered message.item_type does not match item_type".to_owned(),
                ));
            }
            let pending_dedup = effective_dedup_key(&pending.dedup_key, pending.id.as_str());
            let message_dedup = effective_dedup_key(&message.dedup_key, message.id.as_str());
            if message.source != pending.source
                || message.content != pending.content
                || message.wake != pending.wake
                || message.metadata != pending.metadata
                || message.created_at != pending.created_at
                || message_dedup != pending_dedup
            {
                return Err(StorageError::InvalidEvent(
                    "inbox.delivered message payload does not match pending inbox item".to_owned(),
                ));
            }
            conn.execute(
                "DELETE FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                params![payload.inbox_id.as_str(), thread_id.as_str()],
            )?;
            insert_message_row(conn, message, seq_i64, created_i64)?;
            update_notification_state(
                conn,
                payload.inbox_id.as_str(),
                &["admitted", "pending"],
                "delivered",
            )?;
        }
        EventPayload::InboxCancelled(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let found: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                    params![payload.inbox_id.as_str(), thread_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if found.is_none() {
                return Err(StorageError::InvalidEvent(format!(
                    "pending inbox item {} does not exist in thread {thread_id}",
                    payload.inbox_id
                )));
            }
            conn.execute(
                "DELETE FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                params![payload.inbox_id.as_str(), thread_id.as_str()],
            )?;
            let target = match payload.reason {
                InboxCancelReason::User => "cancelled",
                InboxCancelReason::WaitConsumed => "consumed_by_wait",
            };
            update_notification_state(
                conn,
                payload.inbox_id.as_str(),
                &["admitted", "pending"],
                target,
            )?;
        }
        EventPayload::InboxDeliveryChanged(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let item_json: Option<String> = conn
                .query_row(
                    "SELECT item_json FROM inbox_items WHERE id = ?1 AND thread_id = ?2",
                    params![payload.inbox_id.as_str(), thread_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            let item_json = item_json.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "pending inbox item {} does not exist in thread {thread_id}",
                    payload.inbox_id
                ))
            })?;
            let mut item = codec::decode_inbox_item(&json::parse(&item_json)?)?;
            item.delivery = payload.delivery;
            let updated = json::to_string(&codec::encode_inbox_item(&item))?;
            conn.execute(
                "UPDATE inbox_items SET delivery = ?1, item_json = ?2
                 WHERE id = ?3 AND thread_id = ?4",
                params![
                    codec::delivery_str(payload.delivery),
                    updated,
                    payload.inbox_id.as_str(),
                    thread_id.as_str()
                ],
            )?;
            if payload.delivery == agos_domain::Delivery::Steer {
                conn.execute(
                    "INSERT OR IGNORE INTO wake_signals (seq, thread_id, created_at)
                     VALUES (?1, ?2, ?3)",
                    params![seq_i64, thread_id.as_str(), created_i64],
                )?;
            }
        }
        EventPayload::ModelRequested(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if !logical_message_exists(conn, thread_id, &payload.trigger_message_id)? {
                return Err(StorageError::InvalidEvent(format!(
                    "model.requested trigger message {} does not exist in thread {thread_id} history",
                    payload.trigger_message_id
                )));
            }
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), payload.turn_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StorageError::Conflict(format!(
                    "turn {} already exists in thread {thread_id}",
                    payload.turn_id
                )));
            }
            let message_ids_json = ids_json(&payload.message_ids)?;
            conn.execute(
                "INSERT INTO model_requests
                 (seq, bot_id, thread_id, turn_id, trigger_message_id, reply_message_id,
                  message_ids_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    payload.turn_id.as_str(),
                    payload.trigger_message_id.as_str(),
                    payload.reply_message_id.as_str(),
                    message_ids_json,
                    created_i64
                ],
            )?;
            conn.execute(
                "INSERT INTO turns
                 (thread_id, turn_id, bot_id, trigger_message_id, reply_message_id,
                  message_ids_json, requested_seq, requested_at, history_only)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0)",
                params![
                    thread_id.as_str(),
                    payload.turn_id.as_str(),
                    bot_id.as_str(),
                    payload.trigger_message_id.as_str(),
                    payload.reply_message_id.as_str(),
                    message_ids_json,
                    seq_i64,
                    created_i64
                ],
            )?;
        }
        EventPayload::ModelResponded(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let row: Option<TurnModelRow> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, failed_seq, reply_message_id, history_only
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), payload.turn_id.as_str()],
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
            let (requested, responded, failed, reply_id, history_only) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "model.responded references unknown turn {} in thread {thread_id}",
                    payload.turn_id
                ))
            })?;
            if history_only != 0 || requested.is_none() {
                return Err(StorageError::InvalidEvent(format!(
                    "model.responded turn {} has no active model.requested",
                    payload.turn_id
                )));
            }
            if responded.is_some() || failed.is_some() {
                return Err(StorageError::Conflict(format!(
                    "turn {} already has a terminal model event",
                    payload.turn_id
                )));
            }
            if reply_id != payload.reply_message_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "model.responded reply_message_id {} does not match turn reply {reply_id}",
                    payload.reply_message_id
                )));
            }
            let content_json = json::to_string(&JsonValue::Array(
                payload.content.iter().map(content_block_json).collect(),
            ))?;
            let usage_json = payload.usage.as_ref().map(json::to_string).transpose()?;
            conn.execute(
                "INSERT INTO model_responses
                 (seq, bot_id, thread_id, turn_id, reply_message_id, content_json,
                  finish_reason, usage_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    payload.turn_id.as_str(),
                    payload.reply_message_id.as_str(),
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
                    payload.turn_id.as_str()
                ],
            )?;
        }
        EventPayload::ModelFailed(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let error_json = json::to_string(&codec::encode_error_ref(&payload.error))?;
            let row: Option<TurnModelRow> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, failed_seq, reply_message_id, history_only
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), payload.turn_id.as_str()],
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
            if let Some((requested, responded, failed, reply_id, history_only)) = row {
                if history_only != 0 {
                    // Orphan terminal presentation row: keep it conflict-free.
                    if failed.is_none() {
                        conn.execute(
                            "UPDATE turns SET failed_seq = ?1, error_json = ?2
                             WHERE thread_id = ?3 AND turn_id = ?4 AND failed_seq IS NULL",
                            params![
                                seq_i64,
                                error_json,
                                thread_id.as_str(),
                                payload.turn_id.as_str()
                            ],
                        )?;
                    }
                    return Ok(());
                }
                if requested.is_none() {
                    return Err(StorageError::InvalidEvent(format!(
                        "model.failed turn {} has no model.requested in thread {thread_id}",
                        payload.turn_id
                    )));
                }
                if responded.is_some() || failed.is_some() {
                    return Err(StorageError::Conflict(format!(
                        "turn {} already has a terminal model event",
                        payload.turn_id
                    )));
                }
                if reply_id != payload.reply_message_id.as_str() {
                    return Err(StorageError::InvalidEvent(format!(
                        "model.failed reply_message_id {} does not match turn reply {reply_id}",
                        payload.reply_message_id
                    )));
                }
                conn.execute(
                    "UPDATE turns SET failed_seq = ?1, error_json = ?2
                     WHERE thread_id = ?3 AND turn_id = ?4
                       AND responded_seq IS NULL AND failed_seq IS NULL",
                    params![
                        seq_i64,
                        error_json,
                        thread_id.as_str(),
                        payload.turn_id.as_str()
                    ],
                )?;
            } else if fork_init_segment {
                conn.execute(
                    "INSERT INTO turns
                     (thread_id, turn_id, bot_id, trigger_message_id, reply_message_id,
                      message_ids_json, requested_seq, requested_at, failed_seq, error_json,
                      history_only)
                     VALUES (?1, ?2, ?3, ?4, ?5, NULL, NULL, NULL, ?6, ?7, 1)",
                    params![
                        thread_id.as_str(),
                        payload.turn_id.as_str(),
                        bot_id.as_str(),
                        payload.trigger_message_id.as_str(),
                        payload.reply_message_id.as_str(),
                        seq_i64,
                        error_json
                    ],
                )?;
            } else {
                return Err(StorageError::InvalidEvent(format!(
                    "model.failed references unknown turn {} in thread {thread_id}; orphan terminal rows are only allowed in fork init",
                    payload.turn_id
                )));
            }
        }
        EventPayload::MessageAppended(message) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if &message.thread_id != thread_id {
                return Err(StorageError::InvalidEvent(format!(
                    "message thread {} does not match event thread {thread_id}",
                    message.thread_id
                )));
            }
            let is_special = message.content.iter().any(ContentBlock::is_special);
            if message.item_type.is_some()
                && !(is_special && message.item_type == Some(agos_domain::ItemType::Synthetic))
            {
                return Err(StorageError::InvalidEvent(
                    "message.appended non-inbox message must have item_type null".to_owned(),
                ));
            }
            validate_special_message(message).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid special block message: {error}"))
            })?;
            validate_appended_message_shape(conn, thread_id, message, fork_init_segment)?;
            insert_message_row(conn, message, seq_i64, created_i64)?;
        }
        EventPayload::StepCheckpointed(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let mut seen = HashSet::new();
            for message_id in &payload.consumed_message_ids {
                if !seen.insert(message_id.clone()) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate message id {message_id} in step.checkpointed"
                    )));
                }
            }
            let row: Option<TurnCheckpointRow> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, failed_seq, checkpointed_seq,
                            reply_message_id, history_only
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), payload.turn_id.as_str()],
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
            let consumed_json = ids_json(&payload.consumed_message_ids)?;
            if fork_init_segment {
                match row {
                    Some((_, _, _, checkpointed, _, history_only)) if history_only != 0 => {
                        if checkpointed.is_none() {
                            conn.execute(
                                "UPDATE turns SET checkpointed_seq = ?1
                                 WHERE thread_id = ?2 AND turn_id = ?3 AND checkpointed_seq IS NULL",
                                params![
                                    seq_i64,
                                    thread_id.as_str(),
                                    payload.turn_id.as_str()
                                ],
                            )?;
                        }
                        conn.execute(
                            "INSERT OR IGNORE INTO checkpoints
                             (seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json,
                              created_at, history_only)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1)",
                            params![
                                seq_i64,
                                bot_id.as_str(),
                                thread_id.as_str(),
                                payload.turn_id.as_str(),
                                payload.reply_message_id.as_str(),
                                consumed_json,
                                created_i64
                            ],
                        )?;
                        return Ok(());
                    }
                    None => {
                        conn.execute(
                            "INSERT INTO turns
                             (thread_id, turn_id, bot_id, trigger_message_id, reply_message_id,
                              message_ids_json, requested_seq, requested_at, checkpointed_seq,
                              history_only)
                             VALUES (?1, ?2, ?3, NULL, ?4, NULL, NULL, NULL, ?5, 1)",
                            params![
                                thread_id.as_str(),
                                payload.turn_id.as_str(),
                                bot_id.as_str(),
                                payload.reply_message_id.as_str(),
                                seq_i64
                            ],
                        )?;
                        conn.execute(
                            "INSERT OR IGNORE INTO checkpoints
                             (seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json,
                              created_at, history_only)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1)",
                            params![
                                seq_i64,
                                bot_id.as_str(),
                                thread_id.as_str(),
                                payload.turn_id.as_str(),
                                payload.reply_message_id.as_str(),
                                consumed_json,
                                created_i64
                            ],
                        )?;
                        return Ok(());
                    }
                    Some(row) => {
                        validate_active_checkpoint(
                            conn,
                            thread_id,
                            &payload.turn_id,
                            &payload.reply_message_id,
                            &payload.consumed_message_ids,
                            &row,
                        )?;
                    }
                }
            } else {
                let row = row.ok_or_else(|| {
                    StorageError::InvalidEvent(format!(
                        "step.checkpointed references unknown turn {} in thread {thread_id}",
                        payload.turn_id
                    ))
                })?;
                validate_active_checkpoint(
                    conn,
                    thread_id,
                    &payload.turn_id,
                    &payload.reply_message_id,
                    &payload.consumed_message_ids,
                    &row,
                )?;
            }
            conn.execute(
                "INSERT INTO checkpoints
                 (seq, bot_id, thread_id, turn_id, reply_message_id, consumed_json, created_at,
                  history_only)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
                params![
                    seq_i64,
                    bot_id.as_str(),
                    thread_id.as_str(),
                    payload.turn_id.as_str(),
                    payload.reply_message_id.as_str(),
                    consumed_json,
                    created_i64
                ],
            )?;
            conn.execute(
                "UPDATE turns SET checkpointed_seq = ?1
                 WHERE thread_id = ?2 AND turn_id = ?3 AND checkpointed_seq IS NULL",
                params![seq_i64, thread_id.as_str(), payload.turn_id.as_str()],
            )?;
        }
        EventPayload::ExecutionInterrupted(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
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
        EventPayload::TurnResumed(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if payload.attempt == 0 {
                return Err(StorageError::InvalidEvent(
                    "turn.resumed attempt must be >= 1".to_owned(),
                ));
            }
            if !logical_message_exists(conn, thread_id, &payload.trigger_message_id)? {
                return Err(StorageError::InvalidEvent(format!(
                    "turn.resumed trigger message {} does not exist in thread {thread_id} history",
                    payload.trigger_message_id
                )));
            }
            let existing: i64 = conn.query_row(
                "SELECT COUNT(*) FROM turn_resumes WHERE thread_id = ?1 AND trigger_message_id = ?2",
                params![thread_id.as_str(), payload.trigger_message_id.as_str()],
                |row| row.get(0),
            )?;
            let expected = u32::try_from(existing)
                .map_err(|_| StorageError::InvalidEvent("resume counter overflow".to_owned()))?
                .checked_add(1)
                .ok_or_else(|| StorageError::InvalidEvent("resume counter overflow".to_owned()))?;
            if payload.attempt != expected {
                return Err(StorageError::InvalidEvent(format!(
                    "turn.resumed attempt {} must equal {expected}",
                    payload.attempt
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
                    payload.trigger_message_id.as_str(),
                    i64::from(payload.attempt),
                    created_i64
                ],
            )?;
        }
        EventPayload::ToolCallStarted(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if payload.attempt != 1 {
                return Err(StorageError::InvalidEvent(format!(
                    "tool.call.started attempt must be 1 in v0, got {}",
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
            let turn: Option<(Option<i64>, Option<i64>, String, i64)> = conn
                .query_row(
                    "SELECT requested_seq, responded_seq, reply_message_id, history_only
                     FROM turns WHERE thread_id = ?1 AND turn_id = ?2",
                    params![thread_id.as_str(), payload.turn_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let (requested, responded, turn_reply, history_only) = turn.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "tool.call.started references unknown turn {} in thread {thread_id}",
                    payload.turn_id
                ))
            })?;
            if history_only != 0 || requested.is_none() || responded.is_none() {
                return Err(StorageError::Conflict(format!(
                    "tool.call.started turn {} must be responded and active",
                    payload.turn_id
                )));
            }
            if turn_reply != payload.reply_message_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "tool.call.started reply_message_id {} does not match turn reply {turn_reply}",
                    payload.reply_message_id
                )));
            }
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM tool_calls WHERE call_id = ?1 AND history_only = 0",
                    params![payload.call_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                return Err(StorageError::Conflict(format!(
                    "tool call {} already exists",
                    payload.call_id
                )));
            }
            let existing_key: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM tool_calls
                     WHERE bot_id = ?1 AND idempotency_key = ?2 AND history_only = 0",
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
            let input_json = json::to_string(&payload.input)?;
            conn.execute(
                "INSERT INTO tool_calls
                 (thread_id, call_id, bot_id, turn_id, reply_message_id, provider_call_id,
                  tool_name, input_json, idempotency_key, status, started_at, history_only)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'started', ?10, 0)",
                params![
                    thread_id.as_str(),
                    payload.call_id.as_str(),
                    bot_id.as_str(),
                    payload.turn_id.as_str(),
                    payload.reply_message_id.as_str(),
                    payload.provider_call_id,
                    payload.tool_name,
                    input_json,
                    payload.idempotency_key,
                    created_i64
                ],
            )?;
        }
        EventPayload::ToolCallCompleted(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            match payload.status {
                ToolCompletedStatus::Ok => {
                    if payload.error.is_some() {
                        return Err(StorageError::InvalidEvent(
                            "tool.call.completed status ok must have error null".to_owned(),
                        ));
                    }
                }
                ToolCompletedStatus::Error => {
                    if payload.error.is_none() {
                        return Err(StorageError::InvalidEvent(
                            "tool.call.completed status error requires error details".to_owned(),
                        ));
                    }
                }
            }
            let row: Option<(String, i64)> = conn
                .query_row(
                    "SELECT status, history_only FROM tool_calls
                     WHERE thread_id = ?1 AND call_id = ?2",
                    params![thread_id.as_str(), payload.call_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (status, history_only) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!("tool call {} does not exist", payload.call_id))
            })?;
            if history_only != 0 {
                return Err(StorageError::InvalidEvent(format!(
                    "tool call {} is history-only and cannot complete",
                    payload.call_id
                )));
            }
            if status != "started" {
                return Err(StorageError::Conflict(format!(
                    "tool call {} already has terminal status {status}",
                    payload.call_id
                )));
            }
            let result_json = payload.result.as_ref().map(json::to_string).transpose()?;
            let error_json = payload
                .error
                .as_ref()
                .map(|error| json::to_string(&codec::encode_error_ref(error)))
                .transpose()?;
            conn.execute(
                "UPDATE tool_calls
                 SET status = 'completed', result_json = ?1, error_json = ?2, finished_at = ?3
                 WHERE thread_id = ?4 AND call_id = ?5 AND status = 'started'",
                params![
                    result_json,
                    error_json,
                    created_i64,
                    thread_id.as_str(),
                    payload.call_id.as_str()
                ],
            )?;
        }
        EventPayload::ToolCallFailed(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let error_json = json::to_string(&codec::encode_error_ref(&payload.error))?;
            let row: Option<(String, i64)> = conn
                .query_row(
                    "SELECT status, history_only FROM tool_calls
                     WHERE thread_id = ?1 AND call_id = ?2",
                    params![thread_id.as_str(), payload.call_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            match row {
                Some((_, history_only)) if history_only != 0 => {
                    // Orphan presentation row: idempotent, never conflicts.
                    return Ok(());
                }
                Some((status, _)) => {
                    if status != "started" {
                        return Err(StorageError::Conflict(format!(
                            "tool call {} already has terminal status {status}",
                            payload.call_id
                        )));
                    }
                    conn.execute(
                        "UPDATE tool_calls
                         SET status = 'failed', error_json = ?1, finished_at = ?2
                         WHERE thread_id = ?3 AND call_id = ?4 AND status = 'started'",
                        params![
                            error_json,
                            created_i64,
                            thread_id.as_str(),
                            payload.call_id.as_str()
                        ],
                    )?;
                }
                None if fork_init_segment => {
                    conn.execute(
                        "INSERT INTO tool_calls
                         (thread_id, call_id, bot_id, status, error_json, finished_at, history_only)
                         VALUES (?1, ?2, ?3, 'failed', ?4, ?5, 1)",
                        params![
                            thread_id.as_str(),
                            payload.call_id.as_str(),
                            bot_id.as_str(),
                            error_json,
                            created_i64
                        ],
                    )?;
                }
                None => {
                    return Err(StorageError::InvalidEvent(format!(
                        "tool call {} does not exist in thread {thread_id}",
                        payload.call_id
                    )));
                }
            }
        }
        EventPayload::JobStarted(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if payload.job_id != payload.call_id {
                return Err(StorageError::InvalidEvent(
                    "job.started job_id must equal call_id in v0".to_owned(),
                ));
            }
            if payload.tool_name.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "job.started tool_name must not be empty".to_owned(),
                ));
            }
            if payload.background && payload.notification_id.is_none() {
                return Err(StorageError::InvalidEvent(
                    "job.started background=true requires notification_id".to_owned(),
                ));
            }
            if !payload.background && payload.notification_id.is_some() {
                return Err(StorageError::InvalidEvent(
                    "job.started foreground Job must have notification_id null".to_owned(),
                ));
            }
            let call: Option<JobToolCallRow> = conn
                .query_row(
                    "SELECT turn_id, reply_message_id, tool_name, status, history_only
                     FROM tool_calls WHERE thread_id = ?1 AND call_id = ?2",
                    params![thread_id.as_str(), payload.call_id.as_str()],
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
            let (call_turn, call_reply, tool_name, status, history_only) =
                call.ok_or_else(|| {
                    StorageError::InvalidEvent(format!(
                        "job.started references unknown tool call {}",
                        payload.call_id
                    ))
                })?;
            if history_only != 0
                || tool_name != payload.tool_name
                || call_turn.as_deref() != Some(payload.turn_id.as_str())
                || call_reply.as_deref() != Some(payload.reply_message_id.as_str())
            {
                return Err(StorageError::InvalidEvent(format!(
                    "job.started call {} does not match active thread/tool_name/turn/reply",
                    payload.call_id
                )));
            }
            if status == "failed" {
                return Err(StorageError::Conflict(format!(
                    "job.started call {} is already failed",
                    payload.call_id
                )));
            }
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM background_jobs WHERE job_id = ?1",
                    params![payload.job_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                return Err(StorageError::Conflict(format!(
                    "job {} already exists",
                    payload.job_id
                )));
            }
            if let Some(notification_id) = &payload.notification_id {
                let duplicate: Option<i64> = conn
                    .query_row(
                        "SELECT 1 FROM background_jobs WHERE notification_id = ?1",
                        params![notification_id.as_str()],
                        |row| row.get(0),
                    )
                    .optional()?;
                if duplicate.is_some() {
                    return Err(StorageError::Conflict(format!(
                        "notification_id {notification_id} is already assigned"
                    )));
                }
            }
            let input_json = json::to_string(&payload.input)?;
            let notification_state = if payload.notification_id.is_some() {
                "pending"
            } else {
                "none"
            };
            conn.execute(
                "INSERT INTO background_jobs
                 (job_id, bot_id, thread_id, call_id, turn_id, reply_message_id,
                  job_started_seq, tool_name, job_type, input_json, child_thread_id, status,
                  background, notification_id, notification_state, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'running', ?12, ?13, ?14, ?15)",
                params![
                    payload.job_id.as_str(),
                    bot_id.as_str(),
                    thread_id.as_str(),
                    payload.call_id.as_str(),
                    payload.turn_id.as_str(),
                    payload.reply_message_id.as_str(),
                    seq_i64,
                    payload.tool_name,
                    codec::job_type_str(payload.job_type),
                    input_json,
                    payload.child_thread_id.as_ref().map(ThreadId::as_str),
                    i64::from(payload.background),
                    payload.notification_id.as_ref().map(MessageId::as_str),
                    notification_state,
                    created_i64
                ],
            )?;
        }
        EventPayload::JobBackgrounded(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            let row: Option<(String, i64, Option<String>)> = conn
                .query_row(
                    "SELECT status, background, notification_id FROM background_jobs
                     WHERE job_id = ?1 AND thread_id = ?2",
                    params![payload.job_id.as_str(), thread_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let (status, background, existing_notification) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "job {} does not exist in thread {thread_id}",
                    payload.job_id
                ))
            })?;
            if status != "running" || background != 0 || existing_notification.is_some() {
                return Err(StorageError::Conflict(format!(
                    "job {} is not a running foreground Job awaiting background conversion",
                    payload.job_id
                )));
            }
            let duplicate: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM background_jobs WHERE notification_id = ?1",
                    params![payload.notification_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if duplicate.is_some() {
                return Err(StorageError::Conflict(format!(
                    "notification_id {} is already assigned",
                    payload.notification_id
                )));
            }
            conn.execute(
                "UPDATE background_jobs
                 SET background = 1, notification_id = ?1, notification_state = 'pending'
                 WHERE job_id = ?2 AND status = 'running' AND background = 0
                   AND notification_id IS NULL",
                params![payload.notification_id.as_str(), payload.job_id.as_str()],
            )?;
        }
        EventPayload::JobCompleted(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if payload.status == JobStatus::Running {
                return Err(StorageError::InvalidEvent(
                    "job.completed cannot use running status".to_owned(),
                ));
            }
            if payload.status == JobStatus::Completed && payload.error.is_some() {
                return Err(StorageError::InvalidEvent(
                    "job.completed completed status must have error null".to_owned(),
                ));
            }
            if payload.status == JobStatus::Error && payload.error.is_none() {
                return Err(StorageError::InvalidEvent(
                    "job.completed error status requires error details".to_owned(),
                ));
            }
            let row: Option<(String, Option<String>, String)> = conn
                .query_row(
                    "SELECT status, notification_id, notification_state FROM background_jobs
                     WHERE job_id = ?1 AND thread_id = ?2",
                    params![payload.job_id.as_str(), thread_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let (status, notification_id, state) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!(
                    "job {} does not exist in thread {thread_id}",
                    payload.job_id
                ))
            })?;
            if status != "running" {
                return Err(StorageError::Conflict(format!(
                    "job {} already has terminal status {status}",
                    payload.job_id
                )));
            }
            let suppressed = payload.notification_suppressed_by_wait.unwrap_or(false);
            let next_notification_state = if suppressed && notification_id.is_some() {
                "consumed_by_wait"
            } else {
                match state.as_str() {
                    "none" => "none",
                    "pending" => "pending",
                    "admitted" => "admitted",
                    "delivered" => "delivered",
                    "cancelled" => "cancelled",
                    "consumed_by_wait" => "consumed_by_wait",
                    other => {
                        return Err(StorageError::InvalidEvent(format!(
                            "invalid stored notification_state {other:?}"
                        )));
                    }
                }
            };
            let result_json = payload.result.as_ref().map(json::to_string).transpose()?;
            let error_json = payload
                .error
                .as_ref()
                .map(|error| json::to_string(&codec::encode_error_ref(error)))
                .transpose()?;
            let timeout = payload.timeout.map(i64::from);
            conn.execute(
                "UPDATE background_jobs
                 SET status = ?1, result_json = ?2, output_text = ?3, error_json = ?4,
                     timeout = ?5, completed_at = ?6, notification_state = ?7
                 WHERE job_id = ?8 AND thread_id = ?9 AND status = 'running'",
                params![
                    codec::job_status_str(payload.status),
                    result_json,
                    payload.output,
                    error_json,
                    timeout,
                    created_i64,
                    next_notification_state,
                    payload.job_id.as_str(),
                    thread_id.as_str()
                ],
            )?;
        }
        EventPayload::JobWaitConsumed(payload) => {
            let _ = ensure_thread_writable(conn, thread_id, bot_id, kind)?;
            if payload.wait_call_ids.is_empty() {
                return Err(StorageError::InvalidEvent(
                    "job.wait_consumed requires at least one wait call id".to_owned(),
                ));
            }
            let mut seen = HashSet::new();
            for call_id in &payload.wait_call_ids {
                if !seen.insert(call_id.clone()) {
                    return Err(StorageError::InvalidEvent(format!(
                        "duplicate wait call id {call_id} in job.wait_consumed"
                    )));
                }
            }
            let row: Option<(String, String, Option<String>, String)> = conn
                .query_row(
                    "SELECT thread_id, status, notification_id, notification_state
                     FROM background_jobs WHERE job_id = ?1",
                    params![payload.job_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let (row_thread, status, row_notification, state) = row.ok_or_else(|| {
                StorageError::InvalidEvent(format!("job {} does not exist", payload.job_id))
            })?;
            if row_thread != thread_id.as_str() {
                return Err(StorageError::InvalidEvent(format!(
                    "job.wait_consumed thread {thread_id} does not own job {}",
                    payload.job_id
                )));
            }
            if status == "running" {
                return Err(StorageError::InvalidEvent(format!(
                    "job.wait_consumed requires terminal job {}",
                    payload.job_id
                )));
            }
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM job_wait_consumed WHERE job_id = ?1",
                    params![payload.job_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                return Ok(());
            }
            if !matches!(state.as_str(), "pending" | "admitted") {
                return Err(StorageError::InvalidEvent(format!(
                    "job.wait_consumed requires pending/admitted notification, found {state}"
                )));
            }
            if row_notification.as_deref()
                != payload.notification_id.as_ref().map(MessageId::as_str)
            {
                return Err(StorageError::InvalidEvent(
                    "job.wait_consumed notification_id does not match job ledger".to_owned(),
                ));
            }
            let wait_json = ids_json(&payload.wait_call_ids)?;
            conn.execute(
                "INSERT INTO job_wait_consumed
                 (job_id, seq, thread_id, wait_call_ids_json, notification_id)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    payload.job_id.as_str(),
                    seq_i64,
                    thread_id.as_str(),
                    wait_json,
                    payload.notification_id.as_ref().map(MessageId::as_str)
                ],
            )?;
            conn.execute(
                "UPDATE background_jobs SET notification_state = 'consumed_by_wait'
                 WHERE job_id = ?1 AND notification_state IN ('pending', 'admitted')",
                params![payload.job_id.as_str()],
            )?;
        }
        EventPayload::TurnStarted(_)
        | EventPayload::TurnBlockStarted(_)
        | EventPayload::TurnTextDelta(_)
        | EventPayload::TurnCompleted(_)
        | EventPayload::TurnFailed(_)
        | EventPayload::ToolProgress(_) => {
            return Err(StorageError::InvalidEvent(format!(
                "{} is volatile and cannot be projected",
                kind.as_str()
            )));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_active_checkpoint(
    conn: &Connection,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    reply_message_id: &MessageId,
    consumed_message_ids: &[MessageId],
    row: &TurnCheckpointRow,
) -> Result<(), StorageError> {
    let (requested, responded, failed, checkpointed, turn_reply, history_only) = row;
    if *history_only != 0 || requested.is_none() || responded.is_none() || failed.is_some() {
        return Err(StorageError::InvalidEvent(format!(
            "step.checkpointed turn {turn_id} must have an active model response and no terminal failure"
        )));
    }
    if checkpointed.is_some() {
        return Err(StorageError::Conflict(format!(
            "turn {turn_id} is already checkpointed"
        )));
    }
    if turn_reply != reply_message_id.as_str() {
        return Err(StorageError::InvalidEvent(format!(
            "step.checkpointed reply_message_id {reply_message_id} does not match turn reply {turn_reply}"
        )));
    }
    if !logical_message_exists(conn, thread_id, reply_message_id)? {
        return Err(StorageError::InvalidEvent(format!(
            "checkpoint reply message {reply_message_id} is not in thread {thread_id} history"
        )));
    }
    for message_id in consumed_message_ids {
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
                    "checkpoint consumed message {message_id} is not in own thread {thread_id} history"
                )));
            }
        }
    }
    Ok(())
}

fn content_block_json(block: &ContentBlock) -> JsonValue {
    codec::encode_content_block(block)
}

fn validate_appended_message_shape(
    conn: &Connection,
    thread_id: &ThreadId,
    message: &Message,
    fork_init_segment: bool,
) -> Result<(), StorageError> {
    let has_tool_result = message
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolResult { .. }));
    let is_tool_source = matches!(message.source, MessageSource::Tool { .. });
    if !has_tool_result && !is_tool_source {
        return Ok(());
    }
    if message.content.len() != 1 {
        return Err(StorageError::InvalidEvent(
            "tool result message must contain exactly one ToolResult block".to_owned(),
        ));
    }
    let ContentBlock::ToolResult {
        call_id,
        is_error,
        provenance,
        ..
    } = &message.content[0]
    else {
        return Err(StorageError::InvalidEvent(
            "tool result message must contain a ToolResult block".to_owned(),
        ));
    };
    let MessageSource::Tool { name: source_name } = &message.source else {
        return Err(StorageError::InvalidEvent(
            "tool result message source must be tool {name}".to_owned(),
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
    if message.wake {
        return Err(StorageError::InvalidEvent(
            "tool result message must have wake=false".to_owned(),
        ));
    }
    let effective = effective_dedup_key(&message.dedup_key, message.id.as_str());
    if effective != call_id.as_str() {
        return Err(StorageError::InvalidEvent(format!(
            "tool result message dedup_key {effective} must equal call_id {call_id}"
        )));
    }
    if fork_init_segment {
        return Ok(());
    }
    let row: Option<(String, String, Option<String>)> = conn
        .query_row(
            "SELECT status, tool_name, error_json FROM tool_calls
             WHERE thread_id = ?1 AND call_id = ?2",
            params![thread_id.as_str(), call_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let (status, tool_name, error_json) = row.ok_or_else(|| {
        StorageError::InvalidEvent(format!(
            "tool result message references unknown tool call {call_id} in thread {thread_id}"
        ))
    })?;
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

fn insert_message_row(
    conn: &Connection,
    message: &Message,
    seq: i64,
    created_at: i64,
) -> Result<(), StorageError> {
    validate_special_message(message).map_err(|error| {
        StorageError::InvalidEvent(format!("invalid special block message: {error}"))
    })?;
    let existing: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM messages WHERE id = ?1",
            params![message.id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if existing.is_some() {
        return Err(StorageError::Conflict(format!(
            "message {} already exists",
            message.id
        )));
    }
    let dedup_key = effective_dedup_key(&message.dedup_key, message.id.as_str());
    let duplicate: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM messages WHERE thread_id = ?1 AND dedup_key = ?2",
            params![message.thread_id.as_str(), dedup_key],
            |row| row.get(0),
        )
        .optional()?;
    if duplicate.is_some() {
        return Err(StorageError::Conflict(format!(
            "thread {} already has dedup key {dedup_key}",
            message.thread_id
        )));
    }
    let message_json = json::to_string(&codec::encode_message(message))?;
    let item_type = message.item_type.map(codec::item_type_str);
    conn.execute(
        "INSERT INTO messages
         (id, thread_id, message_json, item_type, wake, dedup_key, created_at, first_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            message.id.as_str(),
            message.thread_id.as_str(),
            message_json,
            item_type,
            i64::from(message.wake),
            dedup_key,
            created_at,
            seq
        ],
    )?;
    conn.execute(
        "INSERT INTO thread_history (thread_id, seq, message_id) VALUES (?1, ?2, ?3)",
        params![message.thread_id.as_str(), seq, message.id.as_str()],
    )?;
    Ok(())
}

fn update_notification_state(
    conn: &Connection,
    inbox_id: &str,
    from_states: &[&str],
    to_state: &str,
) -> Result<(), StorageError> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT job_id, notification_state FROM background_jobs WHERE notification_id = ?1",
            params![inbox_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((job_id, current)) = row
        && from_states.contains(&current.as_str())
    {
        conn.execute(
            "UPDATE background_jobs SET notification_state = ?1 WHERE job_id = ?2",
            params![to_state, job_id],
        )?;
    }
    Ok(())
}
