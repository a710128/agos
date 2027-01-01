//! Model input projection helpers using anchor-bounded TaskScoped windows.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/models.md

use crate::types::{ProjectionScope, TaskAnchor, TaskContext, TaskWindow, ToolSpec};
use agos_domain::{
    ContentBlock, EventPayload, LogicalHistory, Message, MessageId, Provenance, RootTurnKey,
    ThreadId, TurnId,
};
use agos_model::{
    ERROR_CONTEXT_MARKER, ModelInput, ModelOptions, SystemSection, TailBlock, ToolDefinition,
    assemble_full_input, assemble_task_scoped_input,
};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Stable marker for fork/task instruction tail blocks.
pub const TASK_INSTRUCTION_MARKER: &str = "<agos_task_instruction>";

/// Read-only snapshot collected after draft sealing and before hook execution.
pub(crate) struct ProjectionSnapshot {
    pub(crate) bot_id: agos_domain::BotId,
    pub(crate) thread_id: ThreadId,
    pub(crate) root: RootTurnKey,
    pub(crate) trigger_message_id: MessageId,
    pub(crate) task_tag: Option<agos_domain::TaskTag>,
    pub(crate) task_context: TaskContext,
    pub(crate) history: LogicalHistory,
    pub(crate) delivered_message_ids: Vec<MessageId>,
    pub(crate) scope: ProjectionScope,
    pub(crate) task_instruction: Option<String>,
    pub(crate) error_context: Option<(MessageId, agos_domain::TerminalErrorRef)>,
    pub(crate) context_hooks: Vec<Arc<dyn crate::types::ContextHook>>,
}

impl ProjectionSnapshot {
    pub(crate) fn wake_ctx(&self) -> crate::types::WakeCtx {
        crate::types::WakeCtx {
            bot_id: self.bot_id.clone(),
            thread_id: self.thread_id.clone(),
            root: self.root.clone(),
            trigger_message_id: self.trigger_message_id.clone(),
            task_tag: self.task_tag.clone(),
            task_context: self.task_context.clone(),
            history: self.history.clone(),
            delivered_message_ids: self.delivered_message_ids.clone(),
        }
    }
}

/// Convert tool specs into neutral model definitions with real JSON schemas.
///
/// Domain parameter values are converted through the model-layer helper; the
/// thread crate does not depend on a JSON toolkit directly.
pub(crate) fn tool_definitions(specs: &[ToolSpec]) -> Vec<ToolDefinition> {
    specs
        .iter()
        .map(|spec| {
            let mut definition = ToolDefinition::new(
                spec.name.as_str(),
                agos_model::tool_schema_from_domain(&spec.parameters),
            );
            if let Some(description) = &spec.description {
                definition = definition.with_description(description.clone());
            }
            definition
        })
        .collect()
}

/// Build one model input from a sealed snapshot, static system sections, and
/// hook-produced tail blocks.
pub(crate) fn build_projection_input(
    snapshot: &ProjectionSnapshot,
    hook_blocks: Vec<TailBlock>,
    system_sections: Vec<SystemSection>,
    tools: Vec<ToolDefinition>,
    options: ModelOptions,
) -> ModelInput {
    let viewer = snapshot.thread_id.clone();
    match &snapshot.scope {
        ProjectionScope::Full => {
            let messages: Vec<Message> = snapshot
                .history
                .iter_messages()
                .map(|message| message.with_thread_id(viewer.clone()))
                .collect();
            let tail_blocks = compose_tail_blocks(snapshot, &messages, hook_blocks);
            assemble_full_input(messages, tools, options, tail_blocks)
                .with_system_sections(system_sections)
        }
        ProjectionScope::TaskScoped(window) => {
            let messages = task_scoped_messages(
                &snapshot.history,
                window,
                &viewer,
                &snapshot.trigger_message_id,
            );
            let tail_blocks = compose_tail_blocks(snapshot, &messages, hook_blocks);
            // The anchor window and own tail are already bounded by the thread
            // layer; pass the full composed length so the model helper does not
            // drop the anchor prefix when the own tail grows.
            let composed_len = messages.len();
            assemble_task_scoped_input(&messages, composed_len, tail_blocks, tools, options)
                .with_system_sections(system_sections)
        }
    }
}

fn compose_tail_blocks(
    snapshot: &ProjectionSnapshot,
    messages: &[Message],
    hook_blocks: Vec<TailBlock>,
) -> Vec<TailBlock> {
    let mut blocks = Vec::new();
    if let Some((target, error)) = &snapshot.error_context
        && messages.iter().any(|message| &message.id == target)
    {
        blocks.push(TailBlock::notice(
            Provenance::System,
            ERROR_CONTEXT_MARKER,
            error_context_content(error),
        ));
    }
    if matches!(snapshot.scope, ProjectionScope::TaskScoped(_))
        && let Some(instruction) = &snapshot.task_instruction
    {
        blocks.push(TailBlock::context(
            Provenance::System,
            TASK_INSTRUCTION_MARKER,
            instruction.clone(),
        ));
    }
    blocks.extend(hook_blocks);
    blocks
}

/// Select the bounded TaskScoped input: anchor window plus this task's own tail.
///
/// The anchor window is bounded to `recent` messages ending at the anchor
/// boundary. The own tail is every message in the task thread's own trailing
/// segments (init hint, task input, assistant replies, tool results). Source
/// thread messages after the anchor are never included.
pub(crate) fn task_scoped_messages(
    history: &LogicalHistory,
    window: &TaskWindow,
    viewer: &ThreadId,
    current_trigger_id: &MessageId,
) -> Vec<Message> {
    let segments = history.segments();
    let mut selected: std::collections::BTreeMap<(usize, usize), Message> =
        std::collections::BTreeMap::new();
    if window.recent > 0 {
        let boundary = match &window.anchor {
            TaskAnchor::Fresh => None,
            TaskAnchor::TriggerBatch => find_trigger_batch_boundary(segments, current_trigger_id),
            TaskAnchor::RootTurn(key) => find_root_turn_boundary(segments, key),
        };
        if let Some((end_segment, end_message)) = boundary {
            let mut remaining = window.recent;
            'outer: for segment_index in (0..=end_segment).rev() {
                let segment = &segments[segment_index];
                let message_end = if segment_index == end_segment {
                    (end_message + 1).min(segment.messages.len())
                } else {
                    segment.messages.len()
                };
                for message_index in (0..message_end).rev() {
                    selected.insert(
                        (segment_index, message_index),
                        segment.messages[message_index].with_thread_id(viewer.clone()),
                    );
                    remaining -= 1;
                    if remaining == 0 {
                        break 'outer;
                    }
                }
            }
        }
    }
    // Own tail: own segments are the contiguous suffix produced by this task.
    let own_start = segments
        .iter()
        .rposition(|segment| &segment.owner_thread_id != viewer)
        .map(|index| index + 1)
        .unwrap_or(0);
    for (segment_index, segment) in segments.iter().enumerate().skip(own_start) {
        for (message_index, message) in segment.messages.iter().enumerate() {
            selected.insert(
                (segment_index, message_index),
                message.with_thread_id(viewer.clone()),
            );
        }
    }
    selected.into_values().collect()
}

fn find_trigger_batch_boundary(
    segments: &[Arc<agos_domain::HistorySegment>],
    current_trigger_id: &MessageId,
) -> Option<(usize, usize)> {
    for segment_index in (0..segments.len()).rev() {
        let segment = &segments[segment_index];
        let mut delivered = BTreeSet::new();
        let mut contains_current_trigger = false;
        for event in segment.events.iter() {
            if let EventPayload::InboxDelivered(payload) = &event.payload {
                if payload.message.id == *current_trigger_id {
                    contains_current_trigger = true;
                    break;
                }
                if payload.item_type != agos_domain::ItemType::Synthetic {
                    delivered.insert(payload.message.id.clone());
                }
            }
        }
        if contains_current_trigger || delivered.is_empty() {
            continue;
        }
        for message_index in (0..segment.messages.len()).rev() {
            if delivered.contains(&segment.messages[message_index].id) {
                return Some((segment_index, message_index));
            }
        }
        if !segment.messages.is_empty() {
            return Some((segment_index, segment.messages.len() - 1));
        }
    }
    None
}

fn find_root_turn_boundary(
    segments: &[Arc<agos_domain::HistorySegment>],
    key: &RootTurnKey,
) -> Option<(usize, usize)> {
    let trigger_position = find_message_position(segments, &key.trigger_message_id)?;
    let mut root_ids = BTreeSet::new();
    root_ids.insert(key.trigger_message_id.clone());
    let mut call_ids = BTreeSet::new();
    let mut turn_ids: BTreeSet<TurnId> = BTreeSet::new();
    let mut seen_request = false;
    let mut stop_segment = segments.len();
    'segments: for (segment_index, segment) in segments.iter().enumerate().skip(trigger_position.0)
    {
        for event in segment.events.iter() {
            match &event.payload {
                EventPayload::ModelRequested(payload) => {
                    if payload.trigger_message_id == key.trigger_message_id {
                        seen_request = true;
                        turn_ids.insert(payload.turn_id.clone());
                        root_ids.insert(payload.reply_message_id.clone());
                        root_ids.insert(payload.trigger_message_id.clone());
                    } else if seen_request {
                        stop_segment = segment_index;
                        break 'segments;
                    }
                }
                EventPayload::ModelResponded(payload) if turn_ids.contains(&payload.turn_id) => {
                    root_ids.insert(payload.reply_message_id.clone());
                }
                EventPayload::ModelFailed(payload) if turn_ids.contains(&payload.turn_id) => {
                    root_ids.insert(payload.reply_message_id.clone());
                }
                EventPayload::StepCheckpointed(payload) if turn_ids.contains(&payload.turn_id) => {
                    root_ids.insert(payload.reply_message_id.clone());
                }
                EventPayload::ToolCallStarted(payload) if turn_ids.contains(&payload.turn_id) => {
                    call_ids.insert(payload.call_id.clone());
                }
                EventPayload::JobStarted(payload) if turn_ids.contains(&payload.turn_id) => {
                    call_ids.insert(payload.call_id.clone());
                }
                _ => {}
            }
        }
    }
    let mut boundary = trigger_position;
    for (segment_index, segment) in segments
        .iter()
        .enumerate()
        .take(stop_segment)
        .skip(trigger_position.0)
    {
        for (message_index, message) in segment.messages.iter().enumerate() {
            let matches_call = message.content.iter().any(|block| match block {
                ContentBlock::ToolCall { call_id, .. }
                | ContentBlock::ToolResult { call_id, .. } => call_ids.contains(call_id),
                ContentBlock::Text { .. } => false,
            }) || call_ids
                .iter()
                .any(|call_id| message.dedup_key == call_id.as_str());
            if (root_ids.contains(&message.id) || matches_call)
                && (segment_index, message_index) > boundary
            {
                boundary = (segment_index, message_index);
            }
        }
    }
    Some(boundary)
}

fn find_message_position(
    segments: &[Arc<agos_domain::HistorySegment>],
    message_id: &MessageId,
) -> Option<(usize, usize)> {
    for (segment_index, segment) in segments.iter().enumerate().rev() {
        for (message_index, message) in segment.messages.iter().enumerate().rev() {
            if &message.id == message_id {
                return Some((segment_index, message_index));
            }
        }
    }
    None
}

/// Build a deterministic notice content for an error context tail block.
pub fn error_context_content(error: &agos_domain::TerminalErrorRef) -> String {
    match &error.agos_code {
        Some(code) => format!("{}: {}", code, error.message),
        None => error.message.clone(),
    }
}
