//! Built-in `wait` tool semantics over own Jobs and subagent children.
//!
//! Spec: docs/architecture/tools.md

use crate::engine::ToolEngine;
use crate::error;
use crate::runtime::{ToolCallContext, ToolInvoker, ToolRuntime};
use agos_domain::{JsonValue, ThreadId, ToolCallId};
use agos_thread::{ToolError, ToolExecution, ToolSpec, Waitability};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Build the `wait` tool JSON schema.
pub fn wait_tool_parameters() -> JsonValue {
    let string = JsonValue::Object(BTreeMap::from([(
        "type".to_owned(),
        JsonValue::String("string".to_owned()),
    )]));
    let integer = JsonValue::Object(BTreeMap::from([
        ("type".to_owned(), JsonValue::String("integer".to_owned())),
        ("minimum".to_owned(), JsonValue::Integer(0)),
    ]));
    JsonValue::Object(BTreeMap::from([
        ("type".to_owned(), JsonValue::String("object".to_owned())),
        (
            "properties".to_owned(),
            JsonValue::Object(BTreeMap::from([
                ("job_id".to_owned(), string.clone()),
                ("child_thread_id".to_owned(), string),
                ("timeout_ms".to_owned(), integer),
            ])),
        ),
        ("additionalProperties".to_owned(), JsonValue::Bool(false)),
    ]))
}

/// Build the `wait` tool specification.
pub fn wait_tool_spec() -> ToolSpec {
    ToolSpec::new("wait", wait_tool_parameters())
        .with_description("Wait for an owned background Job or subagent child")
        .with_waitability(Waitability::NonWaitable)
}

struct WaitToolInvoker {
    engine: ToolEngine,
}

fn invalid(message: impl Into<String>) -> ToolError {
    ToolError::new(message).with_code(error::INVALID_ARGUMENTS)
}

fn parse_timeout(value: Option<&JsonValue>) -> Result<Option<u64>, ToolError> {
    match value {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::Integer(number)) if *number >= 0 => Ok(Some(*number as u64)),
        Some(JsonValue::Unsigned(number)) => Ok(Some(*number)),
        Some(_) => Err(invalid("timeout_ms must be a non-negative integer")),
    }
}

impl ToolInvoker for WaitToolInvoker {
    fn invoke(&self, ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        let JsonValue::Object(map) = &ctx.request.input else {
            return Err(invalid("wait input must be an object"));
        };
        let job_id_raw = match map.get("job_id") {
            Some(JsonValue::String(value)) => Some(value.as_str()),
            Some(JsonValue::Null) | None => None,
            _ => return Err(invalid("job_id must be a string")),
        };
        let child_raw = match map.get("child_thread_id") {
            Some(JsonValue::String(value)) => Some(value.as_str()),
            Some(JsonValue::Null) | None => None,
            _ => return Err(invalid("child_thread_id must be a string")),
        };
        if job_id_raw.is_some() == child_raw.is_some() {
            return Err(invalid(
                "wait requires exactly one of job_id or child_thread_id",
            ));
        }
        let timeout_ms = parse_timeout(map.get("timeout_ms"))?;
        let owner = &ctx.task.thread_id;
        let wait_call = &ctx.request.call_id;
        let cancel = &ctx.cancellation;
        let host = ctx.host.as_ref().map(|host| host.as_ref());
        let result = if let Some(raw) = job_id_raw {
            let job_id =
                ToolCallId::parse(raw).map_err(|_| invalid(format!("invalid job_id {raw:?}")))?;
            self.engine
                .wait_job(owner, wait_call, &job_id, timeout_ms, Some(cancel))?
        } else {
            let raw = child_raw.expect("checked child present");
            let child = ThreadId::parse(raw)
                .map_err(|_| invalid(format!("invalid child_thread_id {raw:?}")))?;
            self.engine
                .wait_child(owner, wait_call, &child, timeout_ms, host, Some(cancel))?
        };
        Ok(result.to_tool_execution())
    }
}

/// Construct the built-in `wait` invoker over an engine handle.
pub fn wait_tool_invoker(engine: ToolEngine) -> Arc<dyn ToolInvoker> {
    Arc::new(WaitToolInvoker { engine })
}

/// Register the built-in `wait` tool in a runtime; returns `true` if it won.
pub fn register_wait_tool(runtime: &mut ToolRuntime) -> bool {
    let spec = wait_tool_spec();
    let invoker = wait_tool_invoker(runtime.engine());
    runtime.register_invoker(spec, invoker)
}
