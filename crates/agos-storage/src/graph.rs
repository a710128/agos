//! History graph validation and projection rebuild.
//!
//! Spec: docs/architecture/persistence.md

use crate::codec;
use crate::error::StorageError;
use crate::json;
use crate::query::parse_stored_thread;
use crate::view::RebuildReport;
use agos_domain::events::EventPayload;
use agos_domain::{BotId, EventKind, SegmentId, ThreadId, Timestamp};
use rusqlite::{Connection, OptionalExtension, params};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};

pub(crate) fn validate_history_graph_conn(conn: &Connection) -> Result<(), StorageError> {
    #[derive(Clone)]
    struct SegRow {
        owner: String,
        parent: Option<String>,
    }
    let mut segments: BTreeMap<String, SegRow> = BTreeMap::new();
    {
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
        for row in rows {
            let (id, owner, parent, first_seq, last_seq) = row?;
            if SegmentId::parse(&id).is_err() {
                return Err(StorageError::corrupt(
                    None,
                    Some(&id),
                    "invalid stored segment id",
                ));
            }
            if parse_stored_thread(&owner, None, Some(&id)).is_err() {
                return Err(StorageError::corrupt(
                    None,
                    Some(&id),
                    "invalid stored owner thread id",
                ));
            }
            if let Some(parent) = &parent
                && SegmentId::parse(parent).is_err()
            {
                return Err(StorageError::corrupt(
                    None,
                    Some(&id),
                    "invalid stored parent segment id",
                ));
            }
            if last_seq < first_seq {
                return Err(StorageError::corrupt(
                    None,
                    Some(&id),
                    "segment last_seq < first_seq",
                ));
            }
            let _ = (first_seq, last_seq);
            segments.insert(id, SegRow { owner, parent });
        }
    }
    if segments.is_empty() {
        // Empty graph is valid (fresh database).
    }
    let mut threads: BTreeMap<String, (String, Option<String>, String, Option<String>)> =
        BTreeMap::new();
    {
        let mut stmt = conn
            .prepare("SELECT id, bot_id, parent_thread_id, status, head_segment_id FROM threads")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })?;
        for row in rows {
            let (id, bot, parent, status, head) = row?;
            threads.insert(id, (bot, parent, status, head));
        }
    }
    // Parent existence.
    for (id, seg) in &segments {
        let owner_thread = parse_stored_thread(&seg.owner, None, Some(id))?;
        if !threads.contains_key(&seg.owner) {
            return Err(StorageError::corrupt(
                Some(&owner_thread),
                Some(id),
                "segment owner thread is missing",
            ));
        }
        if let Some(parent) = &seg.parent
            && !segments.contains_key(parent)
        {
            return Err(StorageError::corrupt(
                Some(&owner_thread),
                Some(id),
                format!("missing parent segment {parent}"),
            ));
        }
    }
    // Cycle detection via path marking.
    let mut state: HashMap<String, u8> = HashMap::new();
    for id in segments.keys() {
        let mut path = Vec::new();
        let mut current = Some(id.clone());
        while let Some(node) = current {
            match state.get(&node).copied().unwrap_or(0) {
                2 => break,
                1 => {
                    let owner = parse_stored_thread(&segments[&node].owner, None, Some(&node))?;
                    return Err(StorageError::corrupt(
                        Some(&owner),
                        Some(&node),
                        "cycle in segment parent chain",
                    ));
                }
                _ => {}
            }
            state.insert(node.clone(), 1);
            path.push(node.clone());
            current = segments[&node].parent.clone();
        }
        for node in path {
            state.insert(node, 2);
        }
    }
    // Own segments single line and head consistency.
    let mut by_owner: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (id, seg) in &segments {
        by_owner
            .entry(seg.owner.clone())
            .or_default()
            .push(id.clone());
    }
    let mut own_root: BTreeMap<String, String> = BTreeMap::new();
    for (owner, owned) in &by_owner {
        let owner_thread = parse_stored_thread(owner, None, owned.first().map(String::as_str))?;
        let mut roots = Vec::new();
        let mut child_of: HashMap<String, String> = HashMap::new();
        for id in owned {
            let seg = &segments[id];
            match &seg.parent {
                Some(parent) if segments[parent].owner == *owner => {
                    if let Some(existing) = child_of.insert(parent.clone(), id.clone()) {
                        return Err(StorageError::corrupt(
                            Some(&owner_thread),
                            Some(parent),
                            format!("own segments branch at {parent} into {existing} and {id}"),
                        ));
                    }
                }
                _ => roots.push(id.clone()),
            }
        }
        if roots.len() != 1 {
            return Err(StorageError::corrupt(
                Some(&owner_thread),
                roots.first().map(String::as_str),
                format!("own segments are not a single line: {} roots", roots.len()),
            ));
        }
        let root = roots[0].clone();
        let mut visited = HashSet::new();
        let mut current = root.clone();
        loop {
            if !visited.insert(current.clone()) {
                return Err(StorageError::corrupt(
                    Some(&owner_thread),
                    Some(&current),
                    "cycle in own segment chain",
                ));
            }
            match child_of.get(&current) {
                Some(child) => current = child.clone(),
                None => break,
            }
        }
        if visited.len() != owned.len() {
            return Err(StorageError::corrupt(
                Some(&owner_thread),
                Some(&root),
                "own segments are disconnected",
            ));
        }
        let head = current;
        own_root.insert(owner.clone(), root);
        let Some((_, _, _, Some(thread_head))) = threads.get(owner) else {
            if !threads.contains_key(owner) {
                return Err(StorageError::corrupt(
                    Some(&owner_thread),
                    Some(&head),
                    "segment owner thread is missing",
                ));
            }
            return Err(StorageError::corrupt(
                Some(&owner_thread),
                Some(&head),
                "thread head_segment_id is null",
            ));
        };
        if thread_head != &head {
            return Err(StorageError::corrupt(
                Some(&owner_thread),
                Some(&head),
                format!(
                    "thread head_segment_id {thread_head} does not match own chain head {head}"
                ),
            ));
        }
    }
    for (thread_id, (_, _, _, head)) in &threads {
        let thread = parse_stored_thread(thread_id, None, None)?;
        if !by_owner.contains_key(thread_id) {
            return Err(StorageError::corrupt(
                Some(&thread),
                None,
                "thread has no own segments",
            ));
        }
        if let Some(head) = head
            && !segments.contains_key(head)
        {
            return Err(StorageError::corrupt(
                Some(&thread),
                Some(head),
                "thread head segment is missing",
            ));
        }
    }
    // Forks validation.
    {
        let mut stmt = conn.prepare(
            "SELECT thread_id, source_thread_id, prefix_head_segment_id, init_segment_id
             FROM forks",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?;
        let mut raw = Vec::new();
        for row in rows {
            raw.push(row?);
        }
        drop(stmt);
        for (thread_id, source_id, prefix_head, init_segment) in raw {
            let thread = parse_stored_thread(&thread_id, None, None)?;
            let source = parse_stored_thread(&source_id, Some(&thread), None)?;
            let Some((thread_bot, thread_parent, _, _)) = threads.get(&thread_id) else {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    None,
                    "fork thread row is missing",
                ));
            };
            let Some((source_bot, _, _, source_head)) = threads.get(&source_id) else {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    None,
                    format!("fork source thread {source_id} is missing"),
                ));
            };
            if thread_bot != source_bot {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    None,
                    "fork source belongs to another bot",
                ));
            }
            if thread_parent.as_deref() != Some(source_id.as_str()) {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    None,
                    "fork thread parent_thread_id must equal source_thread_id",
                ));
            }
            let Some(init) = segments.get(&init_segment) else {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    Some(&init_segment),
                    "fork init segment is missing",
                ));
            };
            if init.owner != thread_id {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    Some(&init_segment),
                    "fork init segment owner mismatch",
                ));
            }
            if init.parent != prefix_head {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    Some(&init_segment),
                    format!(
                        "fork init segment parent {:?} must equal prefix_head_segment_id {:?}",
                        init.parent, prefix_head
                    ),
                ));
            }
            if own_root.get(&thread_id) != Some(&init_segment) {
                return Err(StorageError::corrupt(
                    Some(&thread),
                    Some(&init_segment),
                    "fork init segment must be the first own segment",
                ));
            }
            if let Some(prefix) = &prefix_head {
                let Some(prefix_seg) = segments.get(prefix) else {
                    return Err(StorageError::corrupt(
                        Some(&thread),
                        Some(prefix),
                        "fork prefix head segment is missing",
                    ));
                };
                if prefix_seg.owner != source_id {
                    return Err(StorageError::corrupt(
                        Some(&thread),
                        Some(prefix),
                        "fork prefix head is not owned by source thread",
                    ));
                }
                let Some(head) = source_head else {
                    return Err(StorageError::corrupt(
                        Some(&source),
                        Some(prefix),
                        "source thread has no head for fork prefix",
                    ));
                };
                let mut current = Some(head.clone());
                let mut found = false;
                let mut guard = 0usize;
                while let Some(node) = current {
                    if &node == prefix {
                        found = true;
                        break;
                    }
                    guard += 1;
                    if guard > segments.len() + 1 {
                        return Err(StorageError::corrupt(
                            Some(&source),
                            Some(&node),
                            "cycle while resolving source prefix head",
                        ));
                    }
                    current = segments.get(&node).and_then(|seg| seg.parent.clone());
                }
                if !found {
                    return Err(StorageError::corrupt(
                        Some(&thread),
                        Some(prefix),
                        "fork prefix head is not in source thread chain",
                    ));
                }
            }
        }
    }
    // Core execution ledger validation.
    {
        let mut stmt = conn.prepare(
            "SELECT thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json
             FROM thread_hook_ledger",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, String>(8)?,
            ))
        })?;
        for row in rows {
            let (
                thread_id,
                scope_kind,
                scope_id,
                owner_kind,
                owner_id,
                stage,
                occurrence,
                outcome,
                block_ids_json,
            ) = row?;
            let parsed = ThreadId::parse(&thread_id).map_err(|error| {
                StorageError::corrupt(
                    None,
                    None,
                    format!("invalid thread_hook_ledger thread id: {error}"),
                )
            })?;
            if !threads.contains_key(&thread_id) {
                return Err(StorageError::corrupt(
                    Some(&parsed),
                    None,
                    "thread_hook_ledger row belongs to a missing thread",
                ));
            }
            let scope = match scope_kind.as_str() {
                "thread" if scope_id.is_empty() => agos_domain::CoreHookScope::Thread,
                "root_turn" => agos_domain::CoreHookScope::RootTurn {
                    trigger_message_id: agos_domain::MessageId::parse(&scope_id).map_err(
                        |error| {
                            StorageError::corrupt(
                                Some(&parsed),
                                None,
                                format!("invalid ledger root_turn trigger id: {error}"),
                            )
                        },
                    )?,
                },
                "message" => agos_domain::CoreHookScope::Message {
                    message_id: agos_domain::MessageId::parse(&scope_id).map_err(|error| {
                        StorageError::corrupt(
                            Some(&parsed),
                            None,
                            format!("invalid ledger message id: {error}"),
                        )
                    })?,
                },
                other => {
                    return Err(StorageError::corrupt(
                        Some(&parsed),
                        None,
                        format!("invalid thread_hook_ledger scope kind {other:?}"),
                    ));
                }
            };
            let decode_stage = |raw: &str| match raw {
                "thread_init" => Ok(agos_domain::CoreHookStage::ThreadInit),
                "fork_init" => Ok(agos_domain::CoreHookStage::ForkInit),
                "first_model_request" => Ok(agos_domain::CoreHookStage::FirstModelRequest),
                "restart_recovery" => Ok(agos_domain::CoreHookStage::RestartRecovery),
                "turn_settled" => Ok(agos_domain::CoreHookStage::TurnSettled),
                "thread_closed" => Ok(agos_domain::CoreHookStage::ThreadClosed),
                "inbox_delivered" => Ok(agos_domain::CoreHookStage::InboxDelivered),
                other => Err(StorageError::corrupt(
                    Some(&parsed),
                    None,
                    format!("invalid thread_hook_ledger stage {other:?}"),
                )),
            };
            let stage_parsed = decode_stage(&stage)?;
            let owner = match owner_kind.as_str() {
                "core" => agos_domain::CoreHookOwner::Core {
                    stage: decode_stage(&owner_id)?,
                },
                "plugin" => {
                    agos_domain::PluginId::new(owner_id.clone()).map_err(|error| {
                        StorageError::corrupt(
                            Some(&parsed),
                            None,
                            format!("invalid thread_hook_ledger plugin id: {error}"),
                        )
                    })?;
                    agos_domain::CoreHookOwner::Plugin {
                        plugin_id: owner_id.clone(),
                    }
                }
                other => {
                    return Err(StorageError::corrupt(
                        Some(&parsed),
                        None,
                        format!("invalid thread_hook_ledger owner kind {other:?}"),
                    ));
                }
            };
            let occurrence = u32::try_from(occurrence).map_err(|_| {
                StorageError::corrupt(
                    Some(&parsed),
                    None,
                    "invalid thread_hook_ledger occurrence".to_owned(),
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
                        Some(&parsed),
                        None,
                        format!("invalid thread_hook_ledger outcome {other:?}"),
                    ));
                }
            };
            let block_value = json::parse(&block_ids_json).map_err(|error| {
                StorageError::corrupt(
                    Some(&parsed),
                    None,
                    format!("invalid thread_hook_ledger block_ids json: {error}"),
                )
            })?;
            let agos_domain::JsonValue::Array(items) = block_value else {
                return Err(StorageError::corrupt(
                    Some(&parsed),
                    None,
                    "thread_hook_ledger block_ids must be an array".to_owned(),
                ));
            };
            let mut block_ids = Vec::new();
            for item in items {
                let agos_domain::JsonValue::String(id) = item else {
                    return Err(StorageError::corrupt(
                        Some(&parsed),
                        None,
                        "thread_hook_ledger block_ids items must be strings".to_owned(),
                    ));
                };
                let block_id = agos_domain::MessageId::parse(&id).map_err(|error| {
                    StorageError::corrupt(
                        Some(&parsed),
                        None,
                        format!("invalid thread_hook_ledger block id: {error}"),
                    )
                })?;
                if !crate::projection::logical_message_exists(conn, &parsed, &block_id).map_err(
                    |error| {
                        StorageError::corrupt(
                            Some(&parsed),
                            None,
                            format!("failed to resolve ledger block reference: {error}"),
                        )
                    },
                )? {
                    return Err(StorageError::corrupt(
                        Some(&parsed),
                        None,
                        format!("thread_hook_ledger block reference {block_id} is missing"),
                    ));
                }
                block_ids.push(block_id);
            }
            let target = match &scope {
                agos_domain::CoreHookScope::Thread => None,
                agos_domain::CoreHookScope::RootTurn { trigger_message_id } => {
                    Some(trigger_message_id)
                }
                agos_domain::CoreHookScope::Message { message_id } => Some(message_id),
            };
            if let Some(target) = target
                && !crate::projection::logical_message_exists(conn, &parsed, target).map_err(
                    |error| {
                        StorageError::corrupt(
                            Some(&parsed),
                            None,
                            format!("failed to resolve ledger scope target: {error}"),
                        )
                    },
                )?
            {
                return Err(StorageError::corrupt(
                    Some(&parsed),
                    None,
                    format!(
                        "thread_hook_ledger scope target {target} is not in thread logical history"
                    ),
                ));
            }
            agos_domain::CoreHookExecution::new(
                scope,
                owner,
                stage_parsed,
                occurrence,
                outcome,
                block_ids,
            )
            .map_err(|error| {
                StorageError::corrupt(
                    Some(&parsed),
                    None,
                    format!("invalid thread_hook_ledger record: {error}"),
                )
            })?;
        }
    }
    // Core-owned structured state validation.
    {
        let mut stmt = conn.prepare("SELECT thread_id, core_state_json FROM thread_core_state")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (thread_id, state_json) = row?;
            let parsed = ThreadId::parse(&thread_id).map_err(|error| {
                StorageError::corrupt(
                    None,
                    None,
                    format!("invalid thread_core_state thread id: {error}"),
                )
            })?;
            if !threads.contains_key(&thread_id) {
                return Err(StorageError::corrupt(
                    Some(&parsed),
                    None,
                    "thread_core_state row belongs to a missing thread",
                ));
            }
            let value = json::parse(&state_json).map_err(|error| {
                StorageError::corrupt(
                    Some(&parsed),
                    None,
                    format!("invalid thread_core_state json: {error}"),
                )
            })?;
            let state = codec::decode_core_thread_state_value(&value).map_err(|error| {
                StorageError::corrupt(
                    Some(&parsed),
                    None,
                    format!("invalid thread_core_state record: {error}"),
                )
            })?;
            for (user_message, context_message) in &state.error_context_attached {
                for target in [user_message, context_message] {
                    if !crate::projection::logical_message_exists(conn, &parsed, target).map_err(
                        |error| {
                            StorageError::corrupt(
                                Some(&parsed),
                                None,
                                format!("failed to resolve core state target: {error}"),
                            )
                        },
                    )? {
                        return Err(StorageError::corrupt(
                            Some(&parsed),
                            None,
                            format!(
                                "thread_core_state target {target} is not in thread logical history"
                            ),
                        ));
                    }
                }
            }
            for trigger in state.restart_recovery.keys() {
                if !crate::projection::logical_message_exists(conn, &parsed, trigger).map_err(
                    |error| {
                        StorageError::corrupt(
                            Some(&parsed),
                            None,
                            format!("failed to resolve core recovery trigger: {error}"),
                        )
                    },
                )? {
                    return Err(StorageError::corrupt(
                        Some(&parsed),
                        None,
                        format!(
                            "thread_core_state recovery trigger {trigger} is not in thread logical history"
                        ),
                    ));
                }
            }
        }
    }
    // Bot plugin registration projection validation.
    {
        let mut stmt = conn.prepare(
            "SELECT bot_id, plugin_id, version_major, version_minor, version_patch, config_json, order_seq
             FROM bot_plugins",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })?;
        for row in rows {
            let (bot_id, plugin_id, major, minor, patch, config_json, order_seq) = row?;
            let parsed_bot = BotId::parse(&bot_id).map_err(|error| {
                StorageError::corrupt(None, None, format!("invalid bot_plugins bot id: {error}"))
            })?;
            let bot_exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM bots WHERE id = ?1",
                    params![bot_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            if bot_exists.is_none() {
                return Err(StorageError::corrupt(
                    None,
                    None,
                    format!("bot_plugins row belongs to a missing bot {bot_id}"),
                ));
            }
            let plugin_id = agos_domain::PluginId::new(plugin_id).map_err(|error| {
                StorageError::corrupt(
                    None,
                    None,
                    format!("invalid bot_plugins plugin id for {parsed_bot}: {error}"),
                )
            })?;
            let to_u16 = |value: i64, name: &str| -> Result<u16, StorageError> {
                u16::try_from(value).map_err(|_| {
                    StorageError::corrupt(None, None, format!("invalid bot_plugins {name}"))
                })
            };
            let version = agos_domain::PluginVersion::new(
                to_u16(major, "version_major")?,
                to_u16(minor, "version_minor")?,
                to_u16(patch, "version_patch")?,
            );
            let config = json::parse(&config_json).map_err(|error| {
                StorageError::corrupt(
                    None,
                    None,
                    format!("invalid bot_plugins config json: {error}"),
                )
            })?;
            let order_seq = u64::try_from(order_seq).map_err(|_| {
                StorageError::corrupt(None, None, "invalid bot_plugins order_seq".to_owned())
            })?;
            let _ = order_seq;
            agos_domain::BotPluginRegistration::new(plugin_id, version, config)
                .validate()
                .map_err(|error| {
                    StorageError::corrupt(
                        None,
                        None,
                        format!("invalid bot_plugins record: {error}"),
                    )
                })?;
        }
    }
    // Bot plugin registration projection must match replayed bot events.
    {
        let mut expected: BTreeMap<
            (String, String),
            (agos_domain::PluginVersion, agos_domain::JsonValue, i64),
        > = BTreeMap::new();
        let mut stmt = conn.prepare(
            "SELECT kind, bot_id, payload FROM event_log
             WHERE thread_id IS NULL AND kind IN
               ('bot.created', 'bot.plugin_registered', 'bot.plugin_unregistered')
             ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (kind_raw, bot_id_raw, payload_raw) = row?;
            let kind = EventKind::parse(&kind_raw).map_err(|error| {
                StorageError::corrupt(None, None, format!("invalid bot event kind: {error}"))
            })?;
            let bot_id = agos_domain::BotId::parse(&bot_id_raw).map_err(|error| {
                StorageError::corrupt(None, None, format!("invalid bot event bot id: {error}"))
            })?;
            let payload = codec::decode_payload_text(kind, &payload_raw).map_err(|error| {
                StorageError::corrupt(None, None, format!("invalid bot event payload: {error}"))
            })?;
            match payload {
                EventPayload::BotCreated(payload) => {
                    for (index, plugin) in payload.plugins.iter().enumerate() {
                        let key = (bot_id.to_string(), plugin.plugin_id.as_str().to_owned());
                        if expected
                            .insert(key, (plugin.version, plugin.config.clone(), index as i64))
                            .is_some()
                        {
                            return Err(StorageError::corrupt(
                                None,
                                None,
                                format!(
                                    "duplicate plugin {} in bot.created for {bot_id}",
                                    plugin.plugin_id
                                ),
                            ));
                        }
                    }
                }
                EventPayload::BotPluginRegistered(payload) => {
                    let key = (bot_id.to_string(), payload.plugin_id.as_str().to_owned());
                    if expected.contains_key(&key) {
                        return Err(StorageError::corrupt(
                            None,
                            None,
                            format!("plugin {} registered twice for {bot_id}", payload.plugin_id),
                        ));
                    }
                    let next_order = expected
                        .iter()
                        .filter(|((expected_bot, _), _)| expected_bot == bot_id.as_str())
                        .map(|(_, (_, _, order))| *order)
                        .max()
                        .map(|order| order.saturating_add(1))
                        .unwrap_or(0);
                    expected.insert(key, (payload.version, payload.config, next_order));
                }
                EventPayload::BotPluginUnregistered(payload) => {
                    let key = (bot_id.to_string(), payload.plugin_id.as_str().to_owned());
                    expected.remove(&key);
                }
                _ => {}
            }
        }
        let mut actual: BTreeMap<
            (String, String),
            (agos_domain::PluginVersion, agos_domain::JsonValue, i64),
        > = BTreeMap::new();
        let mut stmt = conn.prepare(
            "SELECT bot_id, plugin_id, version_major, version_minor, version_patch, config_json, order_seq
             FROM bot_plugins",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })?;
        for row in rows {
            let (bot_id, plugin_id, major, minor, patch, config_json, order_seq) = row?;
            let version = agos_domain::PluginVersion::new(
                u16::try_from(major).map_err(|_| {
                    StorageError::corrupt(None, None, "invalid bot_plugins version")
                })?,
                u16::try_from(minor).map_err(|_| {
                    StorageError::corrupt(None, None, "invalid bot_plugins version")
                })?,
                u16::try_from(patch).map_err(|_| {
                    StorageError::corrupt(None, None, "invalid bot_plugins version")
                })?,
            );
            let config = json::parse(&config_json).map_err(|error| {
                StorageError::corrupt(None, None, format!("invalid bot_plugins config: {error}"))
            })?;
            actual.insert((bot_id, plugin_id), (version, config, order_seq));
        }
        if actual != expected {
            return Err(StorageError::corrupt(
                None,
                None,
                "bot_plugins projection does not match bot plugin events".to_owned(),
            ));
        }
    }
    // Canonical stored messages: validate special block message constraints.
    {
        let mut stmt = conn.prepare("SELECT id, thread_id, message_json FROM messages")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (message_id, thread_id, message_json) = row?;
            let thread = ThreadId::parse(&thread_id).ok();
            let message = codec::decode_message(&json::parse(&message_json).map_err(|error| {
                StorageError::corrupt(
                    thread.as_ref(),
                    None,
                    format!("message {message_id} json: {error}"),
                )
            })?)
            .map_err(|error| {
                StorageError::corrupt(
                    thread.as_ref(),
                    None,
                    format!("stored message {message_id} invalid: {error}"),
                )
            })?;
            if message.id.as_str() != message_id {
                return Err(StorageError::corrupt(
                    thread.as_ref(),
                    None,
                    format!(
                        "stored message id {message_id} does not match payload id {}",
                        message.id
                    ),
                ));
            }
        }
    }
    // Every history_segments row must have matching event_log rows covering
    // its stored first_seq..last_seq range.
    {
        let mut stmt = conn.prepare(
            "SELECT h.segment_id, h.owner_thread_id, h.first_seq, h.last_seq,
                    COUNT(e.seq), MIN(e.seq), MAX(e.seq)
             FROM history_segments h
             LEFT JOIN event_log e ON e.segment_id = h.segment_id
             GROUP BY h.segment_id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, Option<i64>>(5)?,
                row.get::<_, Option<i64>>(6)?,
            ))
        })?;
        let mut raw = Vec::new();
        for row in rows {
            raw.push(row?);
        }
        drop(stmt);
        for (segment_id, owner, first_seq, last_seq, count, min_seq, max_seq) in raw {
            let owner_id = parse_stored_thread(&owner, None, Some(&segment_id))?;
            let expected_count = last_seq
                .checked_sub(first_seq)
                .and_then(|span| span.checked_add(1));
            if expected_count != Some(count)
                || count == 0
                || min_seq != Some(first_seq)
                || max_seq != Some(last_seq)
            {
                return Err(StorageError::corrupt(
                    Some(&owner_id),
                    Some(&segment_id),
                    format!(
                        "segment event rows missing or range mismatch: expected {first_seq}..{last_seq} ({expected_count:?} rows), found count={count} min={min_seq:?} max={max_seq:?}"
                    ),
                ));
            }
        }
    }
    // Event log segment integrity.
    let unknown: i64 = conn.query_row(
        "SELECT COUNT(*) FROM event_log
         WHERE segment_id IS NOT NULL
           AND segment_id NOT IN (SELECT segment_id FROM history_segments)",
        [],
        |row| row.get(0),
    )?;
    if unknown > 0 {
        return Err(StorageError::corrupt(
            None,
            None,
            format!("event_log has {unknown} rows referencing unknown segments"),
        ));
    }
    let mut mismatch_stmt = conn.prepare(
        "SELECT e.segment_id, e.thread_id, h.owner_thread_id, e.segment_parent_id,
                h.parent_segment_id
         FROM event_log e
         JOIN history_segments h ON h.segment_id = e.segment_id
         WHERE e.thread_id IS NOT h.owner_thread_id
            OR e.segment_parent_id IS NOT h.parent_segment_id
         LIMIT 1",
    )?;
    let mismatch = mismatch_stmt
        .query_row([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .optional()?;
    if let Some((seg, _, owner, parent, expected_parent)) = mismatch {
        let owner_id = parse_stored_thread(&owner, None, Some(&seg)).ok();
        return Err(StorageError::corrupt(
            owner_id.as_ref(),
            Some(&seg),
            format!(
                "event_log segment metadata mismatch (parent {parent:?}, expected {expected_parent:?})"
            ),
        ));
    }
    Ok(())
}

pub(crate) fn rebuild_in_conn(conn: &Connection) -> Result<RebuildReport, StorageError> {
    #[derive(Debug)]
    struct RawRow {
        seq: u64,
        kind: EventKind,
        bot_id: BotId,
        thread_id: Option<ThreadId>,
        payload: EventPayload,
        created_at: Timestamp,
        segment_id: Option<SegmentId>,
        segment_parent_id: Option<SegmentId>,
    }
    let mut rows: Vec<RawRow> = Vec::new();
    {
        let mut stmt = conn.prepare(
            "SELECT seq, kind, bot_id, thread_id, payload, created_at,
                    segment_id, segment_parent_id
             FROM event_log ORDER BY seq ASC",
        )?;
        let mapped = stmt.query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        })?;
        let mut raw_rows = Vec::new();
        for row in mapped {
            raw_rows.push(row?);
        }
        drop(stmt);
        for (seq, kind, bot_id, thread_id, payload, created_at, seg_id, seg_parent) in raw_rows {
            let seq = u64::try_from(seq)
                .map_err(|_| StorageError::corrupt(None, seg_id.as_deref(), "negative seq"))?;
            let kind = EventKind::parse(&kind).map_err(|error| {
                StorageError::corrupt(None, seg_id.as_deref(), format!("invalid kind: {error}"))
            })?;
            let bot_id = BotId::parse(&bot_id).map_err(|error| {
                StorageError::corrupt(None, seg_id.as_deref(), format!("invalid bot id: {error}"))
            })?;
            let thread_id = thread_id
                .map(|raw| {
                    ThreadId::parse(&raw).map_err(|error| {
                        StorageError::corrupt(
                            None,
                            seg_id.as_deref(),
                            format!("invalid thread id: {error}"),
                        )
                    })
                })
                .transpose()?;
            let created_at = u64::try_from(created_at)
                .map(Timestamp::from_unix_millis)
                .map_err(|_| {
                    StorageError::corrupt(None, seg_id.as_deref(), "negative timestamp")
                })?;
            let payload = codec::decode_payload_text(kind, &payload).map_err(|error| {
                StorageError::corrupt(None, seg_id.as_deref(), error.to_string())
            })?;
            let segment_id = seg_id
                .as_deref()
                .map(|raw| {
                    SegmentId::parse(raw).map_err(|error| {
                        StorageError::corrupt(
                            None,
                            Some(raw),
                            format!("invalid segment id: {error}"),
                        )
                    })
                })
                .transpose()?;
            let segment_parent_id = seg_parent
                .as_deref()
                .map(|raw| {
                    SegmentId::parse(raw).map_err(|error| {
                        StorageError::corrupt(
                            None,
                            seg_id.as_deref(),
                            format!("invalid parent segment id: {error}"),
                        )
                    })
                })
                .transpose()?;
            rows.push(RawRow {
                seq,
                kind,
                bot_id,
                thread_id,
                payload,
                created_at,
                segment_id,
                segment_parent_id,
            });
        }
    }
    #[derive(Clone)]
    struct SegmentBuild {
        owner: ThreadId,
        parent: Option<SegmentId>,
        first_seq: i64,
        last_seq: i64,
        row_indices: Vec<usize>,
    }
    let mut groups: BTreeMap<String, SegmentBuild> = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        match &row.segment_id {
            Some(segment_id) => {
                if row.kind.is_bot_event() {
                    return Err(StorageError::corrupt(
                        None,
                        Some(segment_id.as_str()),
                        "bot event must not belong to a segment",
                    ));
                }
                if row.kind.is_volatile() {
                    return Err(StorageError::corrupt(
                        row.thread_id.as_ref(),
                        Some(segment_id.as_str()),
                        "volatile event persisted in event_log",
                    ));
                }
                let owner = row.thread_id.clone().ok_or_else(|| {
                    StorageError::corrupt(
                        None,
                        Some(segment_id.as_str()),
                        "thread event missing thread_id",
                    )
                })?;
                if row.thread_id.as_ref() != Some(&owner) {
                    return Err(StorageError::corrupt(
                        Some(&owner),
                        Some(segment_id.as_str()),
                        "segment event thread mismatch",
                    ));
                }
                let seq_i64 = i64::try_from(row.seq).map_err(|_| {
                    StorageError::corrupt(
                        Some(&owner),
                        Some(segment_id.as_str()),
                        "seq out of range",
                    )
                })?;
                match groups.get_mut(segment_id.as_str()) {
                    Some(group) => {
                        if group.owner != owner {
                            return Err(StorageError::corrupt(
                                Some(&owner),
                                Some(segment_id.as_str()),
                                "segment mixes owner threads",
                            ));
                        }
                        if group.parent != row.segment_parent_id {
                            return Err(StorageError::corrupt(
                                Some(&owner),
                                Some(segment_id.as_str()),
                                "segment mixes parent ids",
                            ));
                        }
                        group.first_seq = group.first_seq.min(seq_i64);
                        group.last_seq = group.last_seq.max(seq_i64);
                        group.row_indices.push(index);
                    }
                    None => {
                        groups.insert(
                            segment_id.to_string(),
                            SegmentBuild {
                                owner,
                                parent: row.segment_parent_id.clone(),
                                first_seq: seq_i64,
                                last_seq: seq_i64,
                                row_indices: vec![index],
                            },
                        );
                    }
                }
            }
            None => {
                if !row.kind.is_bot_event() || row.thread_id.is_some() {
                    return Err(StorageError::corrupt(
                        row.thread_id.as_ref(),
                        None,
                        "thread durable event missing segment_id",
                    ));
                }
            }
        }
    }
    for (segment_id, group) in &groups {
        let expected_count = group
            .last_seq
            .checked_sub(group.first_seq)
            .and_then(|span| span.checked_add(1));
        if expected_count != Some(group.row_indices.len() as i64) {
            return Err(StorageError::corrupt(
                Some(&group.owner),
                Some(segment_id),
                format!(
                    "segment event rows missing or non-contiguous: expected {}-{} ({} rows in group)",
                    group.first_seq,
                    group.last_seq,
                    group.row_indices.len()
                ),
            ));
        }
    }
    conn.execute_batch(
        "DELETE FROM history_segments;
         DELETE FROM forks;
         DELETE FROM threads;
         DELETE FROM thread_hook_ledger;
         DELETE FROM thread_core_state;
         DELETE FROM bots;
         DELETE FROM bot_plugins;
         DELETE FROM messages;
         DELETE FROM thread_history;
         DELETE FROM inbox_items;
         DELETE FROM turns;
         DELETE FROM tool_calls;
         DELETE FROM background_jobs;
         DELETE FROM job_wait_consumed;
         DELETE FROM model_requests;
         DELETE FROM model_responses;
         DELETE FROM checkpoints;
         DELETE FROM turn_resumes;
         DELETE FROM execution_interruptions;
         DELETE FROM wake_signals;",
    )?;
    for (segment_id, group) in &groups {
        conn.execute(
            "INSERT INTO history_segments
             (segment_id, owner_thread_id, parent_segment_id, first_seq, last_seq, created_seq)
             VALUES (?1, ?2, ?3, ?4, ?5, ?4)",
            params![
                segment_id,
                group.owner.as_str(),
                group.parent.as_ref().map(SegmentId::as_str),
                group.first_seq,
                group.last_seq
            ],
        )?;
    }
    enum NodeKind {
        Bot(usize),
        Segment(String),
    }
    let mut nodes: Vec<(i64, NodeKind)> = Vec::new();
    let mut bot_rows: Vec<usize> = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if row.segment_id.is_none() {
            bot_rows.push(index);
            nodes.push((row.seq as i64, NodeKind::Bot(index)));
        }
    }
    for (segment_id, group) in &groups {
        nodes.push((group.first_seq, NodeKind::Segment(segment_id.clone())));
    }
    let mut node_by_segment: HashMap<String, usize> = HashMap::new();
    for (index, (_, kind)) in nodes.iter().enumerate() {
        if let NodeKind::Segment(segment_id) = kind {
            node_by_segment.insert(segment_id.clone(), index);
        }
    }
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
    let mut indegree: Vec<usize> = vec![0; nodes.len()];
    for (index, (_, kind)) in nodes.iter().enumerate() {
        if let NodeKind::Segment(segment_id) = kind
            && let Some(group) = groups.get(segment_id)
            && let Some(parent) = &group.parent
        {
            let Some(&parent_index) = node_by_segment.get(parent.as_str()) else {
                return Err(StorageError::corrupt(
                    Some(&group.owner),
                    Some(segment_id),
                    format!("missing parent segment {parent}"),
                ));
            };
            children[parent_index].push(index);
            indegree[index] += 1;
        }
    }
    let mut ready: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::new();
    for (index, (key, _)) in nodes.iter().enumerate() {
        if indegree[index] == 0 {
            ready.push(Reverse((*key, index)));
        }
    }
    let mut processed = 0usize;
    while let Some(Reverse((_, index))) = ready.pop() {
        processed += 1;
        let (_, kind) = &nodes[index];
        match kind {
            NodeKind::Bot(row_index) => {
                let row = &rows[*row_index];
                crate::projection::apply_bot_event(
                    conn,
                    row.seq,
                    &row.bot_id,
                    &row.payload,
                    row.created_at,
                )?;
            }
            NodeKind::Segment(segment_id) => {
                let group = &groups[segment_id];
                let segment_id_parsed = SegmentId::parse(segment_id).map_err(|error| {
                    StorageError::corrupt(
                        Some(&group.owner),
                        Some(segment_id),
                        format!("invalid segment id: {error}"),
                    )
                })?;
                conn.execute(
                    "UPDATE threads SET head_segment_id = ?1 WHERE id = ?2",
                    params![segment_id, group.owner.as_str()],
                )?;
                for row_index in &group.row_indices {
                    let row = &rows[*row_index];
                    let thread_id = row.thread_id.clone().ok_or_else(|| {
                        StorageError::corrupt(
                            Some(&group.owner),
                            Some(segment_id),
                            "thread event missing thread_id",
                        )
                    })?;
                    crate::projection::apply_thread_event(
                        conn,
                        row.seq,
                        &row.bot_id,
                        &thread_id,
                        &row.payload,
                        row.created_at,
                        Some(&segment_id_parsed),
                        false,
                    )?;
                }
                conn.execute(
                    "UPDATE threads SET head_segment_id = ?1 WHERE id = ?2",
                    params![segment_id, group.owner.as_str()],
                )?;
            }
        }
        for &child in &children[index] {
            indegree[child] -= 1;
            if indegree[child] == 0 {
                ready.push(Reverse((nodes[child].0, child)));
            }
        }
    }
    if processed != nodes.len() {
        return Err(StorageError::corrupt(
            None,
            None,
            "cycle in history segment graph during rebuild",
        ));
    }
    validate_history_graph_conn(conn)?;
    Ok(RebuildReport {
        events_replayed: rows.len() as u64,
        segments_rebuilt: groups.len() as u64,
    })
}
