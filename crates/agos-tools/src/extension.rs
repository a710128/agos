//! Extension runtime, context hook, and lifecycle adapters for the tools bundle.
//!
//! Spec: docs/architecture/tools.md

use crate::runtime::ToolRuntime;
use crate::unavailable;
use agos_domain::{
    BotId, JobStatus, JobType, JsonValue, MessageId, ThreadId, Timestamp, ToolCallId, TurnId,
    TurnSettled,
};
use agos_model::TailBlock;
use agos_thread::{
    BusySnapshot, ContextHook, ExtError, ExtensionRuntime, IdleStatus, LifecycleObserver,
    OpaqueRow, RestoreCtx, RestoredJob, WakeCtx, WorkCounts,
};
use std::time::Duration;

fn parse_field<'a>(value: &'a JsonValue, key: &str) -> Option<&'a JsonValue> {
    match value {
        JsonValue::Object(map) => map.get(key),
        _ => None,
    }
}

fn parse_string(value: &JsonValue, key: &str) -> Option<String> {
    match parse_field(value, key) {
        Some(JsonValue::String(text)) => Some(text.clone()),
        _ => None,
    }
}

fn parse_bool(value: &JsonValue, key: &str) -> Option<bool> {
    match parse_field(value, key) {
        Some(JsonValue::Bool(flag)) => Some(*flag),
        _ => None,
    }
}

fn parse_job_row(row: &OpaqueRow) -> Result<Option<RestoredJob>, ExtError> {
    let kind = parse_string(&row.payload, "kind");
    if kind.as_deref() != Some("job") {
        return Ok(None);
    }
    let required = |key: &str| -> Result<String, ExtError> {
        parse_string(&row.payload, key)
            .ok_or_else(|| ExtError::new(format!("ledger row {} missing {key}", row.key)))
    };
    let parse_call = |key: &str| -> Result<ToolCallId, ExtError> {
        ToolCallId::parse(required(key)?)
            .map_err(|_| ExtError::new(format!("ledger row {} has invalid {key}", row.key)))
    };
    let parse_message = |key: &str| -> Result<MessageId, ExtError> {
        MessageId::parse(required(key)?)
            .map_err(|_| ExtError::new(format!("ledger row {} has invalid {key}", row.key)))
    };
    let job_id = parse_call("job_id")?;
    let call_id = parse_call("call_id")?;
    let turn_id = TurnId::parse(required("turn_id")?)
        .map_err(|_| ExtError::new(format!("ledger row {} has invalid turn_id", row.key)))?;
    let reply_message_id = parse_message("reply_message_id")?;
    let tool_name = required("tool_name")?;
    let job_type = match parse_string(&row.payload, "job_type").as_deref() {
        Some("shell") | None => JobType::Shell,
        Some("subagent") => JobType::Subagent,
        Some(other) => {
            return Err(ExtError::new(format!(
                "ledger row {} has invalid job_type {other}",
                row.key
            )));
        }
    };
    let status = match parse_string(&row.payload, "status").as_deref() {
        Some("running") | None => JobStatus::Running,
        Some("completed") => JobStatus::Completed,
        Some("error") => JobStatus::Error,
        Some("cancelled") => JobStatus::Cancelled,
        Some(other) => {
            return Err(ExtError::new(format!(
                "ledger row {} has invalid status {other}",
                row.key
            )));
        }
    };
    let background = parse_bool(&row.payload, "background").unwrap_or(false);
    let notification_id = match parse_field(&row.payload, "notification_id") {
        Some(JsonValue::String(value)) => Some(MessageId::parse(value).map_err(|_| {
            ExtError::new(format!(
                "ledger row {} has invalid notification_id",
                row.key
            ))
        })?),
        _ => None,
    };
    let notification_active = parse_bool(&row.payload, "notification_active").unwrap_or(false);
    let child_thread_id = match parse_field(&row.payload, "child_thread_id") {
        Some(JsonValue::String(value)) => Some(ThreadId::parse(value).map_err(|_| {
            ExtError::new(format!(
                "ledger row {} has invalid child_thread_id",
                row.key
            ))
        })?),
        _ => None,
    };
    Ok(Some(RestoredJob {
        job_id,
        call_id,
        turn_id,
        reply_message_id,
        tool_name,
        job_type,
        status,
        background,
        notification_id,
        notification_active,
        child_thread_id,
    }))
}

fn rows_from_ledger(runtime: &ToolRuntime, ctx: &RestoreCtx) -> Result<Vec<OpaqueRow>, ExtError> {
    let hook_rows = runtime
        .load_ledger_rows(&ctx.bot_id, &ctx.thread_id, "agos-tools")
        .map_err(|error| ExtError::new(error.message))?;
    if !hook_rows.is_empty() {
        return Ok(hook_rows
            .into_iter()
            .map(|row| OpaqueRow {
                extension: row.extension,
                key: row.key,
                payload: row.payload,
            })
            .collect());
    }
    if let Some(ledger) = &ctx.ledger {
        return ledger.load_rows(&ctx.bot_id, &ctx.thread_id, "agos-tools");
    }
    Ok(Vec::new())
}

impl ContextHook for ToolRuntime {
    fn on_wake(&self, ctx: &WakeCtx) -> Vec<TailBlock> {
        let available = self.available_tool_names();
        match unavailable::tool_unavailable_notice_for_history(&ctx.history, |name| {
            available.contains(name)
        }) {
            Some(block) => vec![block],
            None => Vec::new(),
        }
    }
}

impl LifecycleObserver for ToolRuntime {
    fn on_turn_settled(&self, _settled: &TurnSettled) {}

    fn on_thread_closed(&self, _bot_id: &BotId, thread_id: &ThreadId) {
        let _ = self
            .engine()
            .cancel_thread_jobs(thread_id, "thread closed", false);
    }
}

impl ExtensionRuntime for ToolRuntime {
    fn name(&self) -> &str {
        "tools"
    }

    fn restore_thread(&self, ctx: &RestoreCtx) -> Result<(), ExtError> {
        let rows = rows_from_ledger(self, ctx)?;
        let mut jobs = Vec::new();
        for row in &rows {
            if let Some(job) = parse_job_row(row)? {
                jobs.push(job);
            }
        }
        if !jobs.is_empty() {
            let _ = self
                .engine()
                .apply_recovery(&ctx.bot_id, &ctx.thread_id, &jobs, &[]);
        }
        Ok(())
    }

    fn bot_deleted(&self, bot_id: &BotId) -> Result<(), ExtError> {
        let _ = self.engine().cancel_bot_jobs(bot_id, "bot deleted", false);
        Ok(())
    }

    fn busy_snapshot(&self) -> BusySnapshot {
        self.engine().busy_snapshot()
    }

    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        self.engine().wait_idle(timeout)
    }

    fn work_counts(&self) -> WorkCounts {
        let engine = self.engine();
        WorkCounts {
            running_jobs: engine.running_jobs(),
            backgrounded_jobs: engine.backgrounded_jobs(),
        }
    }

    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), ExtError> {
        let engine = self.engine();
        for thread_id in closed_threads {
            let _ = engine.cancel_thread_jobs(thread_id, "thread closed", false);
        }
        Ok(())
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        let _ = self.engine().shutdown();
        Ok(())
    }
}

/// Convert a ledger row into a `RestoredJob` when it carries `kind=job`.
pub fn ledger_row_to_restored_job(row: &OpaqueRow) -> Result<Option<RestoredJob>, ExtError> {
    parse_job_row(row)
}

/// Load rows through the injected read-only ledger port for one extension.
pub fn load_hook_ledger_rows(
    runtime: &ToolRuntime,
    bot_id: &BotId,
    thread_id: &ThreadId,
    extension: &str,
) -> Result<Vec<OpaqueRow>, ExtError> {
    let rows = runtime
        .load_ledger_rows(bot_id, thread_id, extension)
        .map_err(|error| ExtError::new(error.message))?;
    Ok(rows
        .into_iter()
        .map(|row| OpaqueRow {
            extension: row.extension,
            key: row.key,
            payload: row.payload,
        })
        .collect())
}

/// Build a deterministic notification timestamp helper for tests.
pub fn zero_timestamp() -> Timestamp {
    Timestamp::from_unix_millis(0)
}
