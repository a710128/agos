//! Real subagent tool wired through `HookHost::spawn_task_thread`.
//!
//! Spec: docs/architecture/tools.md

use crate::engine::{SubagentOutcome, ToolEngine};
use crate::error;
use crate::runtime::{ToolCallContext, ToolInvoker, ToolPreparation, ToolRuntime};
use agos_domain::{
    ContentBlock, Delivery, InboxItem, ItemType, JobType, JsonValue, MessageSource, Provenance,
    SpecialBlock, SpecialPayload, SubagentPromptPayload,
};
use agos_thread::{
    ForkOptions, TaskOrigin, TaskSpec, ToolError, ToolExecution, ToolSpec, Waitability, WakeInput,
};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Build the real `subagent` tool JSON schema.
pub fn subagent_tool_parameters() -> JsonValue {
    let string = JsonValue::Object(BTreeMap::from([(
        "type".to_owned(),
        JsonValue::String("string".to_owned()),
    )]));
    let boolean = JsonValue::Object(BTreeMap::from([(
        "type".to_owned(),
        JsonValue::String("boolean".to_owned()),
    )]));
    JsonValue::Object(BTreeMap::from([
        ("type".to_owned(), JsonValue::String("object".to_owned())),
        (
            "properties".to_owned(),
            JsonValue::Object(BTreeMap::from([
                ("prompt".to_owned(), string),
                ("background".to_owned(), boolean),
            ])),
        ),
        ("additionalProperties".to_owned(), JsonValue::Bool(false)),
    ]))
}

/// Build the real `subagent` tool specification.
pub fn subagent_tool_spec() -> ToolSpec {
    ToolSpec::new("subagent", subagent_tool_parameters())
        .with_description("Run a subagent in an owned child thread")
        .with_waitability(Waitability::Waitable)
}

struct SubagentToolInvoker {
    engine: ToolEngine,
}

fn prompt_from_input(input: &JsonValue) -> String {
    match input {
        JsonValue::String(text) => text.clone(),
        JsonValue::Object(map) => match map.get("prompt") {
            Some(JsonValue::String(text)) => text.clone(),
            _ => String::new(),
        },
        _ => String::new(),
    }
}

impl ToolInvoker for SubagentToolInvoker {
    fn job_type(&self) -> Option<JobType> {
        Some(JobType::Subagent)
    }

    fn prepare(&self, ctx: &ToolCallContext) -> Result<ToolPreparation, ToolError> {
        let hook_host = ctx.hook_host.clone().ok_or_else(|| {
            ToolError::new("subagent requires an injected HookHost")
                .with_code(error::SUBAGENT_UNAVAILABLE)
        })?;
        let prompt = prompt_from_input(&ctx.request.input);
        let title = if prompt.is_empty() {
            "subagent".to_owned()
        } else {
            format!("subagent: {}", prompt.chars().take(32).collect::<String>())
        };
        // Subagents are non-fork Fresh background tasks with their own
        // context/system/tools, not ForkFrom descendants of the source.
        let spec = TaskSpec {
            bot_id: ctx.task.bot_id.clone(),
            title,
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: agos_thread::Durability::Ephemeral,
                ownership: agos_thread::Ownership::BotRootDetached,
                tool_policy: ctx.task.tool_policy.clone(),
                // Prompt is delivered exactly once by the wake synthetic
                // message below; no init hint duplicate.
                hint: None,
                ..ForkOptions::default()
            },
        };
        let child = hook_host.spawn_task_thread(spec).map_err(|host_error| {
            ToolError::new(format!("failed to spawn subagent child: {host_error}"))
                .with_code(error::SUBAGENT_SPAWN_FAILED)
        })?;
        let job_id = ctx
            .job_id
            .clone()
            .unwrap_or_else(|| ctx.request.call_id.clone());
        self.engine.register_subagent_child(
            ctx.task.thread_id.clone(),
            ctx.task.bot_id.clone(),
            child.clone(),
            job_id,
        )?;
        let hook_host = ctx.hook_host.clone().ok_or_else(|| {
            ToolError::new("subagent requires an injected HookHost")
                .with_code(error::SUBAGENT_UNAVAILABLE)
        })?;
        let now = hook_host.now();
        let instruction = if prompt.is_empty() {
            "Run the subagent task.".to_owned()
        } else {
            prompt
        };
        let block = SpecialBlock::new(
            SpecialPayload::SubagentPrompt(SubagentPromptPayload {
                prompt: instruction,
                parent_thread_id: ctx.task.thread_id.clone(),
                description: None,
            })
            .sanitize_markers(),
            Provenance::System,
        )
        .map_err(|error| {
            ToolError::new(error.to_string()).with_code(error::SUBAGENT_SPAWN_FAILED)
        })?;
        let item = InboxItem::from_parts(
            ctx.ids.next_message_id(),
            ItemType::Synthetic,
            Delivery::Steer,
            true,
            MessageSource::System,
            vec![ContentBlock::special(block)],
            format!("subagent:{}:{}", child.as_str(), now.as_unix_millis()),
            None,
            now,
        );
        agos_domain::validate_special_inbox_item(&item).map_err(|error| {
            ToolError::new(error.to_string()).with_code(error::SUBAGENT_SPAWN_FAILED)
        })?;
        if let Err(host_error) = hook_host.wake_thread(&child, WakeInput::new(item)) {
            let _ = self.engine.complete_subagent_child(
                &child,
                crate::engine::SubagentOutcome::Cancelled {
                    reason: format!("failed to wake subagent child: {host_error}"),
                },
            );
            return Err(
                ToolError::new(format!("failed to start subagent child: {host_error}"))
                    .with_code(error::SUBAGENT_SPAWN_FAILED),
            );
        }
        Ok(ToolPreparation {
            child_thread_id: Some(child),
            job_type: Some(JobType::Subagent),
        })
    }

    fn invoke(&self, ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        let child = ctx.child_thread_id().ok_or_else(|| {
            ToolError::new("subagent child thread was not bound to the job")
                .with_code(error::SUBAGENT_UNAVAILABLE)
        })?;
        self.engine
            .wait_subagent_for_handler(&child, &ctx.cancellation)
    }
}

/// Construct the real subagent invoker over an engine handle.
pub fn subagent_tool_invoker(engine: ToolEngine) -> Arc<dyn ToolInvoker> {
    Arc::new(SubagentToolInvoker { engine })
}

/// Register the real `subagent` tool; returns whether it became the owner.
pub fn register_subagent_tool(runtime: &mut ToolRuntime) -> bool {
    let spec = subagent_tool_spec();
    let invoker = subagent_tool_invoker(runtime.engine());
    runtime.register_waitable(spec, invoker, JobType::Subagent)
}

/// Deliver a terminal outcome for a kernel-managed subagent child thread.
pub fn complete_subagent_for_kernel(
    engine: &ToolEngine,
    child_thread_id: &agos_domain::ThreadId,
    outcome: SubagentOutcome,
) -> bool {
    engine.complete_subagent_child(child_thread_id, outcome)
}
