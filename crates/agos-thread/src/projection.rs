//! Model input projection helpers (Full logical history plus static system sections).
//!
//! Spec: docs/architecture/threads.md, docs/architecture/models.md

use crate::types::{TaskContext, ToolSpec};
use agos_domain::{
    HookStateEntry, HookStateScope, HookStateSnapshot, JsonValue, LogicalHistory, Message,
    MessageId, RootTurnKey, ThreadId, ToolPermissionsPayload,
};
use agos_model::{ModelInput, ModelOptions, SystemSection, ToolDefinition, assemble_full_input};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Stable marker for the canonical `ToolPermissions` special block.
pub const TOOL_PERMISSION_MARKER: &str = agos_domain::special::TOOL_PERMISSIONS_MARKER;
/// Thread-scope hook-state key recording the applied tool-permission fingerprint.
pub const THREAD_PERMISSIONS_STATE_KEY: &str = "thread.permissions";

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
    pub(crate) hook_state: agos_domain::HookStateSnapshot,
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
            hook_state: self.hook_state.clone(),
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
/// visible tools. Visible tools are never filtered by policy; a restricted
/// permission policy is carried by a canonical `ToolPermissions` block and
/// dispatch authorization. Special blocks are canonical history messages and
/// are projected in place.
pub(crate) fn build_projection_input(
    snapshot: &ProjectionSnapshot,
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
    assemble_full_input(messages, tools, options).with_system_sections(system_sections)
}

/// Build the canonical `ToolPermissions` payload for a restricted policy.
/// Returns `None` when the policy is `All`.
pub fn tool_permissions_payload(
    policy: &crate::types::ToolPolicy,
    visible_tools: &[&str],
) -> Option<ToolPermissionsPayload> {
    if matches!(policy, crate::types::ToolPolicy::All) {
        return None;
    }
    let mut allowed = Vec::new();
    let mut forbidden = Vec::new();
    for name in visible_tools {
        let tool = crate::types::ToolName::new((*name).to_owned());
        if policy.allows(&tool) {
            allowed.push((*name).to_owned());
        } else {
            forbidden.push((*name).to_owned());
        }
    }
    let list = |names: &[String]| {
        if names.is_empty() {
            "none".to_owned()
        } else {
            names.join(", ")
        }
    };
    Some(ToolPermissionsPayload {
        message: format!(
            "Current tool permissions: allowed tools: {}; forbidden tools: {}. Calling a forbidden tool returns an error without executing it; do not retry it, use an allowed tool instead.",
            list(&allowed),
            list(&forbidden)
        ),
        allowed,
        forbidden,
    })
}

/// Build the Thread-scope hook-state entry recording the current permission
/// policy/visible-tool fingerprint. Returns `None` for unrestricted policy.
pub fn permission_state_entry(
    policy: &crate::types::ToolPolicy,
    visible_tools: &[&str],
) -> Option<HookStateEntry> {
    let payload = tool_permissions_payload(policy, visible_tools)?;
    let value = JsonValue::Object(BTreeMap::from([
        (
            "allowed".to_owned(),
            JsonValue::Array(payload.allowed.into_iter().map(JsonValue::String).collect()),
        ),
        ("applied".to_owned(), JsonValue::Bool(true)),
        (
            "forbidden".to_owned(),
            JsonValue::Array(
                payload
                    .forbidden
                    .into_iter()
                    .map(JsonValue::String)
                    .collect(),
            ),
        ),
    ]));
    HookStateEntry::new(HookStateScope::Thread, THREAD_PERMISSIONS_STATE_KEY, value).ok()
}

/// Whether Thread-scope hook state already records the exact permission
/// fingerprint for this policy and visible tool list.
pub fn permission_state_matches(
    state: &HookStateSnapshot,
    policy: &crate::types::ToolPolicy,
    visible_tools: &[&str],
) -> bool {
    let Some(expected) = permission_state_entry(policy, visible_tools) else {
        return true;
    };
    state.thread_value(THREAD_PERMISSIONS_STATE_KEY) == Some(&expected.value)
}

/// Render the permission note text for a restricted ToolPolicy. Returns
/// `None` when the policy is `All` (no restriction to describe).
pub fn tool_permission_note(
    policy: &crate::types::ToolPolicy,
    visible_tools: &[&str],
) -> Option<String> {
    tool_permissions_payload(policy, visible_tools).map(|payload| payload.message)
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
