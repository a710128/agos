//! Generic history and settled-turn queries over core ports.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md

use crate::core::Core;
use agos_domain::{
    BotId, ContentBlock, EventPayload, HistorySegment, LogicalHistory, MessageId, SegmentId,
    ThreadId, ThreadOrigin, ToolCallId, TurnId, TurnOutcome, TurnSettled,
};
use agos_storage::{HistoryGraph, ThreadRecoverySnapshot};
use agos_thread::HostError;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn host_internal(error: impl std::fmt::Display) -> HostError {
    HostError::Internal(error.to_string())
}

/// List persisted and live Thread identifiers owned by one Bot.
pub(crate) fn list_bot_threads(core: &Core, bot: &BotId) -> Result<Vec<ThreadId>, HostError> {
    let mut ids = BTreeSet::new();
    for thread in core.registry_threads() {
        if thread.bot_id() == bot {
            ids.insert(thread.id().clone());
        }
    }
    let records = core
        .with_storage(|storage| storage.list_threads())
        .map_err(host_internal)?;
    for record in records {
        if &record.bot_id == bot {
            ids.insert(record.thread_id);
        }
    }
    Ok(ids.into_iter().collect())
}

fn segments_from_graph(
    graph: HistoryGraph,
) -> Result<BTreeMap<SegmentId, Arc<HistorySegment>>, HostError> {
    let mut segments: BTreeMap<SegmentId, Arc<HistorySegment>> = BTreeMap::new();
    for dto in graph.segments {
        if segments.contains_key(&dto.segment_id) {
            return Err(HostError::Internal(format!(
                "duplicate segment {} in history graph",
                dto.segment_id
            )));
        }
        let parent = match &dto.parent_segment_id {
            Some(parent_id) => Some(segments.get(parent_id).cloned().ok_or_else(|| {
                HostError::Internal(format!(
                    "segment {} references missing parent {}",
                    dto.segment_id, parent_id
                ))
            })?),
            None => None,
        };
        segments.insert(
            dto.segment_id.clone(),
            Arc::new(HistorySegment::new(
                dto.segment_id,
                dto.owner_thread_id,
                parent,
                dto.events,
                dto.messages,
            )),
        );
    }
    Ok(segments)
}

/// Load the full logical history view for one Bot-owned Thread, live or tombstoned.
pub(crate) fn full_history(
    core: &Core,
    bot: &BotId,
    id: &ThreadId,
) -> Result<LogicalHistory, HostError> {
    if let Some(thread) = core.registry_get(id) {
        if thread.bot_id() != bot {
            return Err(HostError::Conflict(
                "history access denied for caller bot identity".to_owned(),
            ));
        }
        return Ok(thread.logical_history_for_host());
    }
    let record = core
        .with_storage(|storage| storage.get_thread(id))
        .map_err(host_internal)?
        .ok_or(HostError::NotFound)?;
    if &record.bot_id != bot {
        return Err(HostError::Conflict(
            "history access denied for caller bot identity".to_owned(),
        ));
    }
    let Some(head_id) = record.head_segment_id else {
        return Ok(LogicalHistory::from_head(None));
    };
    let graph = core
        .with_storage(|storage| storage.load_history_graph())
        .map_err(host_internal)?;
    let segments = segments_from_graph(graph)?;
    let head = segments.get(&head_id).cloned().ok_or_else(|| {
        HostError::Internal(format!(
            "thread {id} head segment {head_id} missing from history graph"
        ))
    })?;
    Ok(LogicalHistory::from_head(Some(head)))
}

struct RootCandidate {
    trigger_message_id: MessageId,
    start_index: usize,
    turn_ids: Vec<TurnId>,
    message_ids: Vec<MessageId>,
    tool_call_ids: Vec<ToolCallId>,
    failed: bool,
    interrupted: bool,
    resumed: bool,
    exhausted: bool,
    last_response: Option<(TurnId, MessageId, bool)>,
    checkpointed: BTreeSet<TurnId>,
}

fn push_unique_id<T: PartialEq + Clone>(items: &mut Vec<T>, value: T) {
    if !items.contains(&value) {
        items.push(value);
    }
}

fn derive_settled_turns(
    bot_id: &BotId,
    snapshot: &ThreadRecoverySnapshot,
    origin: ThreadOrigin,
) -> Vec<TurnSettled> {
    let history_only: BTreeSet<TurnId> = snapshot
        .turns
        .iter()
        .filter(|turn| turn.history_only)
        .map(|turn| turn.turn_id.clone())
        .collect();
    let mut roots: Vec<RootCandidate> = Vec::new();
    let mut root_by_trigger: BTreeMap<MessageId, usize> = BTreeMap::new();
    let mut root_by_turn: BTreeMap<TurnId, usize> = BTreeMap::new();

    for (index, event) in snapshot.events.iter().enumerate() {
        match &event.payload {
            EventPayload::ModelRequested(payload) if !history_only.contains(&payload.turn_id) => {
                let root_index = *root_by_trigger
                    .entry(payload.trigger_message_id.clone())
                    .or_insert_with(|| {
                        let position = roots.len();
                        roots.push(RootCandidate {
                            trigger_message_id: payload.trigger_message_id.clone(),
                            start_index: index,
                            turn_ids: Vec::new(),
                            message_ids: Vec::new(),
                            tool_call_ids: Vec::new(),
                            failed: false,
                            interrupted: false,
                            resumed: false,
                            exhausted: false,
                            last_response: None,
                            checkpointed: BTreeSet::new(),
                        });
                        position
                    });
                root_by_turn.insert(payload.turn_id.clone(), root_index);
                push_unique_id(&mut roots[root_index].turn_ids, payload.turn_id.clone());
                push_unique_id(
                    &mut roots[root_index].message_ids,
                    payload.trigger_message_id.clone(),
                );
            }
            EventPayload::ModelFailed(payload) if !history_only.contains(&payload.turn_id) => {
                let root_index = *root_by_trigger
                    .entry(payload.trigger_message_id.clone())
                    .or_insert_with(|| {
                        let position = roots.len();
                        roots.push(RootCandidate {
                            trigger_message_id: payload.trigger_message_id.clone(),
                            start_index: index,
                            turn_ids: Vec::new(),
                            message_ids: Vec::new(),
                            tool_call_ids: Vec::new(),
                            failed: false,
                            interrupted: false,
                            resumed: false,
                            exhausted: false,
                            last_response: None,
                            checkpointed: BTreeSet::new(),
                        });
                        position
                    });
                root_by_turn.insert(payload.turn_id.clone(), root_index);
                push_unique_id(&mut roots[root_index].turn_ids, payload.turn_id.clone());
                if payload.error.agos_code.as_deref() == Some("cancelled") {
                    roots[root_index].interrupted = true;
                } else {
                    roots[root_index].failed = true;
                }
                push_unique_id(
                    &mut roots[root_index].message_ids,
                    payload.trigger_message_id.clone(),
                );
            }
            _ => {}
        }
    }
    if roots.is_empty() {
        return Vec::new();
    }
    roots.sort_by_key(|root| root.start_index);

    for (index, event) in snapshot.events.iter().enumerate() {
        match &event.payload {
            EventPayload::InboxDelivered(payload) => {
                let message_id = &payload.message.id;
                if let Some(root_index) = root_by_trigger.get(message_id).copied() {
                    push_unique_id(&mut roots[root_index].message_ids, message_id.clone());
                } else if let Some(root_index) =
                    roots.iter().rposition(|root| root.start_index <= index)
                {
                    push_unique_id(&mut roots[root_index].message_ids, message_id.clone());
                }
            }
            EventPayload::ModelResponded(payload) => {
                if let Some(root_index) = root_by_turn.get(&payload.turn_id).copied() {
                    let has_tool_call = payload
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::ToolCall { .. }));
                    roots[root_index].last_response = Some((
                        payload.turn_id.clone(),
                        payload.reply_message_id.clone(),
                        has_tool_call,
                    ));
                    push_unique_id(
                        &mut roots[root_index].message_ids,
                        payload.reply_message_id.clone(),
                    );
                }
            }
            EventPayload::StepCheckpointed(payload) => {
                if let Some(root_index) = root_by_turn.get(&payload.turn_id).copied() {
                    roots[root_index]
                        .checkpointed
                        .insert(payload.turn_id.clone());
                    push_unique_id(
                        &mut roots[root_index].message_ids,
                        payload.reply_message_id.clone(),
                    );
                }
            }
            EventPayload::ToolCallStarted(payload) => {
                if let Some(root_index) = root_by_turn.get(&payload.turn_id).copied() {
                    push_unique_id(
                        &mut roots[root_index].tool_call_ids,
                        payload.call_id.clone(),
                    );
                }
            }
            EventPayload::MessageAppended(message) => {
                if let Some(root_index) = roots.iter().rposition(|root| root.start_index <= index) {
                    push_unique_id(&mut roots[root_index].message_ids, message.id.clone());
                }
            }
            EventPayload::TurnResumed(payload) => {
                if let Some(root_index) = root_by_trigger.get(&payload.trigger_message_id).copied()
                {
                    roots[root_index].resumed = true;
                }
            }
            EventPayload::ExecutionInterrupted(payload) => {
                if let Some(root_index) = roots.iter().rposition(|root| root.start_index < index) {
                    if payload.reason == "resume_exhausted" {
                        roots[root_index].exhausted = true;
                    } else {
                        roots[root_index].interrupted = true;
                    }
                }
            }
            EventPayload::ThreadTerminated(_) | EventPayload::ThreadDeleted(_) => {
                if let Some(root_index) = roots.iter().rposition(|root| root.start_index < index) {
                    roots[root_index].interrupted = true;
                }
            }
            _ => {}
        }
    }

    // Batch delivery events precede the first model request of a root.
    for root_index in 0..roots.len() {
        let start = roots[root_index].start_index;
        let stop = if root_index == 0 {
            0
        } else {
            roots[root_index - 1].start_index.saturating_add(1)
        };
        let mut scan_index = start;
        while scan_index > stop {
            scan_index -= 1;
            match &snapshot.events[scan_index].payload {
                EventPayload::InboxDelivered(payload) => {
                    push_unique_id(
                        &mut roots[root_index].message_ids,
                        payload.message.id.clone(),
                    );
                }
                _ => break,
            }
        }
    }

    let mut settled = Vec::new();
    for root in roots {
        let outcome = if root.failed || root.exhausted {
            Some(TurnOutcome::Failed)
        } else if let Some((turn_id, _reply_id, has_tool_call)) = &root.last_response {
            if !has_tool_call && root.checkpointed.contains(turn_id) {
                Some(TurnOutcome::Completed)
            } else if root.interrupted && !root.resumed {
                Some(TurnOutcome::Cancelled)
            } else {
                None
            }
        } else if root.interrupted && !root.resumed {
            Some(TurnOutcome::Cancelled)
        } else {
            None
        };
        let Some(outcome) = outcome else {
            continue;
        };
        let final_reply_message_id = if outcome == TurnOutcome::Completed {
            root.last_response
                .as_ref()
                .map(|(_, reply, _)| reply.clone())
        } else {
            None
        };
        let root_turn = agos_domain::RootTurnKey {
            thread_id: snapshot.thread_id.clone(),
            trigger_message_id: root.trigger_message_id.clone(),
        };
        settled.push(TurnSettled {
            bot_id: bot_id.clone(),
            thread_id: snapshot.thread_id.clone(),
            root: root_turn,
            turn_ids: root.turn_ids,
            trigger_message_id: root.trigger_message_id,
            final_reply_message_id,
            message_ids: root.message_ids,
            tool_call_ids: root.tool_call_ids,
            outcome,
            task_tag: None,
            origin,
        });
    }
    settled
}

/// List durable terminal root turns for one Bot in stable storage order.
pub(crate) fn settled_turns(core: &Core, bot: &BotId) -> Result<Vec<TurnSettled>, HostError> {
    let mut records = core
        .with_storage(|storage| storage.list_threads())
        .map_err(host_internal)?;
    records.retain(|record| &record.bot_id == bot);
    records.sort_by(|left, right| left.thread_id.as_str().cmp(right.thread_id.as_str()));
    let mut out = Vec::new();
    for record in records {
        let snapshot = core
            .with_storage(|storage| storage.thread_recovery_snapshot(&record.thread_id))
            .map_err(host_internal)?;
        out.extend(derive_settled_turns(bot, &snapshot, record.origin));
    }
    Ok(out)
}
