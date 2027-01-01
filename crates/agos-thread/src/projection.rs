//! Model input projection helpers (Full logical history plus tail blocks).
//!
//! Spec: docs/architecture/threads.md, docs/architecture/models.md

use crate::types::{TaskContext, ToolSpec};
use agos_domain::{LogicalHistory, Message, MessageId, Provenance, RootTurnKey, ThreadId};
use agos_model::{
    ERROR_CONTEXT_MARKER, ModelInput, ModelOptions, SystemSection, TailBlock, ToolDefinition,
    assemble_full_input,
};
use std::sync::Arc;

/// Stable marker for the tail-only tool permission note.
pub const TOOL_PERMISSION_MARKER: &str = "<agos_tool_permissions>";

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
/// hook-produced tail blocks. Visible tools are never filtered by policy; a
/// restricted permission policy only contributes a tail permission note and dispatch
/// authorization.
pub(crate) fn build_projection_input(
    snapshot: &ProjectionSnapshot,
    hook_blocks: Vec<TailBlock>,
    system_sections: Vec<SystemSection>,
    tools: Vec<ToolDefinition>,
    options: ModelOptions,
) -> ModelInput {
    let viewer = snapshot.thread_id.clone();
    let messages: Vec<Message> = snapshot
        .history
        .iter_messages()
        .map(|message| message.with_thread_id(viewer.clone()))
        .collect();
    let tail_blocks = compose_tail_blocks(snapshot, &messages, &tools, hook_blocks);
    assemble_full_input(messages, tools, options, tail_blocks).with_system_sections(system_sections)
}

/// Render the tail-only permission note for a restricted ToolPolicy. Returns
/// `None` when the policy is `All` (no restriction to describe).
pub fn tool_permission_note(
    policy: &crate::types::ToolPolicy,
    visible_tools: &[&str],
) -> Option<String> {
    if matches!(policy, crate::types::ToolPolicy::All) {
        return None;
    }
    let mut allowed = Vec::new();
    let mut forbidden = Vec::new();
    for name in visible_tools {
        let tool = crate::types::ToolName::new((*name).to_owned());
        if policy.allows(&tool) {
            allowed.push(*name);
        } else {
            forbidden.push(*name);
        }
    }
    let list = |names: &[&str]| {
        if names.is_empty() {
            "none".to_owned()
        } else {
            names.join(", ")
        }
    };
    Some(format!(
        "Current tool permissions: allowed tools: {}; forbidden tools: {}. Calling a forbidden tool returns an error without executing it; do not retry it, use an allowed tool instead.",
        list(&allowed),
        list(&forbidden)
    ))
}

/// Render the dispatch-layer denial text for a forbidden tool call. Lists the
/// exact allowed and forbidden visible tool names.
pub fn permission_denied_message(
    policy: &crate::types::ToolPolicy,
    visible_tools: &[&str],
    denied: &str,
) -> String {
    let mut allowed = Vec::new();
    let mut forbidden = Vec::new();
    for name in visible_tools {
        let tool = crate::types::ToolName::new((*name).to_owned());
        if policy.allows(&tool) {
            allowed.push(*name);
        } else {
            forbidden.push(*name);
        }
    }
    let list = |names: &[&str]| {
        if names.is_empty() {
            "none".to_owned()
        } else {
            names.join(", ")
        }
    };
    format!(
        "Tool {denied} is forbidden in the current state and was not executed. Current tool permissions: allowed tools: {}; forbidden tools: {}. Do not retry this tool; use an allowed tool.",
        list(&allowed),
        list(&forbidden)
    )
}

fn compose_tail_blocks(
    snapshot: &ProjectionSnapshot,
    messages: &[Message],
    tools: &[ToolDefinition],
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
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    if let Some(note) = tool_permission_note(&snapshot.task_context.tool_policy, &names) {
        blocks.push(TailBlock::context(
            Provenance::System,
            TOOL_PERMISSION_MARKER,
            note,
        ));
    }
    blocks.extend(hook_blocks);
    blocks
}

/// Build a deterministic notice content for an error context tail block.
pub fn error_context_content(error: &agos_domain::TerminalErrorRef) -> String {
    match &error.agos_code {
        Some(code) => format!("{}: {}", code, error.message),
        None => error.message.clone(),
    }
}
