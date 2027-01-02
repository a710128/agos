//! Extension runtime, context hook, and lifecycle adapters for the tools bundle.
//!
//! Spec: docs/architecture/tools.md

use crate::engine::{SubagentOutcome, ToolNotificationState};
use crate::error;
use crate::runtime::ToolRuntime;
use crate::unavailable;
use agos_domain::{
    BotId, ContentBlock, JobStatus, JobType, JsonValue, MessageId, MessageSource, Provenance,
    SpecialBlock, SpecialPayload, ThreadId, Timestamp, ToolCallId, TurnId, TurnOutcome,
    TurnSettled,
};
use agos_thread::{
    BusySnapshot, ContextHook, ExtError, ExtensionRuntime, IdleStatus, LifecycleObserver,
    OpaqueRow, RestoreCtx, RestoredJob, RestoredToolCall, SpecialBlockProposal, SpecialBoundary,
    ToolError, WakeCtx, WakeInput, WorkCounts,
};
use std::collections::BTreeMap;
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

fn parse_notification_state(raw: &str) -> Option<ToolNotificationState> {
    match raw {
        "none" => Some(ToolNotificationState::None),
        "pending" => Some(ToolNotificationState::Pending),
        "admitted" => Some(ToolNotificationState::Admitted),
        "delivered" => Some(ToolNotificationState::Delivered),
        "cancelled" => Some(ToolNotificationState::Cancelled),
        "consumed_by_wait" => Some(ToolNotificationState::ConsumedByWait),
        _ => None,
    }
}

fn parse_job_row_detailed(
    row: &OpaqueRow,
) -> Result<Option<(RestoredJob, Option<ToolNotificationState>)>, ExtError> {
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
    let output = parse_string(&row.payload, "output");
    let child_thread_id = match parse_field(&row.payload, "child_thread_id") {
        Some(JsonValue::String(value)) => Some(ThreadId::parse(value).map_err(|_| {
            ExtError::new(format!(
                "ledger row {} has invalid child_thread_id",
                row.key
            ))
        })?),
        _ => None,
    };
    let notification_state = match parse_field(&row.payload, "notification_state") {
        Some(JsonValue::String(value)) => {
            Some(parse_notification_state(value).ok_or_else(|| {
                ExtError::new(format!(
                    "ledger row {} has invalid notification_state {value:?}",
                    row.key
                ))
            })?)
        }
        _ => None,
    };
    Ok(Some((
        RestoredJob {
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
            output,
            child_thread_id,
        },
        notification_state,
    )))
}

fn parse_job_row(row: &OpaqueRow) -> Result<Option<RestoredJob>, ExtError> {
    Ok(parse_job_row_detailed(row)?.map(|(job, _)| job))
}

fn parse_tool_row(row: &OpaqueRow) -> Result<Option<RestoredToolCall>, ExtError> {
    let kind = parse_string(&row.payload, "kind");
    if kind.as_deref() != Some("tool") {
        return Ok(None);
    }
    let required = |key: &str| -> Result<String, ExtError> {
        parse_string(&row.payload, key)
            .ok_or_else(|| ExtError::new(format!("ledger row {} missing {key}", row.key)))
    };
    let call_id = ToolCallId::parse(required("call_id")?)
        .map_err(|_| ExtError::new(format!("ledger row {} has invalid call_id", row.key)))?;
    let turn_id = TurnId::parse(required("turn_id")?)
        .map_err(|_| ExtError::new(format!("ledger row {} has invalid turn_id", row.key)))?;
    let reply_message_id = MessageId::parse(required("reply_message_id")?).map_err(|_| {
        ExtError::new(format!(
            "ledger row {} has invalid reply_message_id",
            row.key
        ))
    })?;
    let tool_name = required("tool_name")?;
    Ok(Some(RestoredToolCall {
        call_id,
        turn_id,
        reply_message_id,
        tool_name,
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
    fn special_proposals(
        &self,
        ctx: &WakeCtx,
        boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        if !matches!(
            boundary,
            SpecialBoundary::FirstModelRequest
                | SpecialBoundary::ForkInit
                | SpecialBoundary::RestartRecovery
        ) {
            return Vec::new();
        }
        let available = self.available_tool_names();
        let previous = ctx
            .hook_state
            .thread_value(unavailable::TOOL_UNAVAILABLE_STATE_KEY);
        let Some((payload, state_entry)) = unavailable::tool_unavailable_proposal_for_history(
            &ctx.history,
            |name| available.contains(name),
            previous,
        ) else {
            return Vec::new();
        };
        let block =
            match SpecialBlock::new(SpecialPayload::ToolUnavailable(payload), Provenance::System) {
                Ok(block) => block,
                Err(_) => return Vec::new(),
            };
        vec![
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, block.payload)
                .with_state_update(state_entry),
        ]
    }
}

impl LifecycleObserver for ToolRuntime {
    fn on_turn_settled(&self, settled: &TurnSettled) {
        let engine = self.engine();
        let Some(subagent) = engine.subagent(&settled.thread_id) else {
            return;
        };
        if subagent.status != crate::SubagentStatus::Running {
            return;
        }
        let outcome = match settled.outcome {
            TurnOutcome::Completed => {
                let output = final_reply_text(self, settled);
                SubagentOutcome::Completed {
                    output,
                    result: None,
                }
            }
            TurnOutcome::Failed => SubagentOutcome::Failed {
                error: ToolError::new("subagent failed").with_code(error::SUBAGENT_FAILED),
            },
            TurnOutcome::Cancelled => SubagentOutcome::Cancelled {
                reason: "subagent cancelled".to_owned(),
            },
        };
        let _ = engine.complete_subagent_child(&settled.thread_id, outcome);
    }

    fn on_thread_closed(&self, _bot_id: &BotId, thread_id: &ThreadId) {
        let engine = self.engine();
        if let Some(subagent) = engine.subagent(thread_id)
            && subagent.status == crate::SubagentStatus::Running
        {
            let _ = engine.complete_subagent_child(
                thread_id,
                SubagentOutcome::Cancelled {
                    reason: "subagent thread closed".to_owned(),
                },
            );
        }
        let _ = engine.cancel_thread_jobs(thread_id, "thread closed", false);
    }

    fn on_inbox_delivered(&self, _bot_id: &BotId, _thread_id: &ThreadId, inbox_id: &MessageId) {
        let engine = self.engine();
        if engine.notification(inbox_id).is_some() {
            let _ = engine.mark_notification_delivered(inbox_id);
        }
    }
}

fn final_reply_text(runtime: &ToolRuntime, settled: &TurnSettled) -> String {
    let Some(reply_id) = &settled.final_reply_message_id else {
        return String::new();
    };
    let Some(host) = runtime.dispatch_env().hook_host.as_ref() else {
        return String::new();
    };
    let Ok(history) = host.full_history(&settled.bot_id, &settled.thread_id) else {
        return String::new();
    };
    history
        .iter_messages()
        .find(|message| &message.id == reply_id)
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<String>()
        })
        .unwrap_or_default()
}

impl ExtensionRuntime for ToolRuntime {
    fn name(&self) -> &str {
        "tools"
    }

    fn restore_thread(&self, ctx: &RestoreCtx) -> Result<(), ExtError> {
        let rows = rows_from_ledger(self, ctx)?;
        let mut jobs = Vec::new();
        let mut open_tools = Vec::new();
        let mut notification_states = BTreeMap::new();
        for row in &rows {
            if let Some((job, state)) = parse_job_row_detailed(row)? {
                if let (Some(notification_id), Some(state)) = (&job.notification_id, state) {
                    notification_states.insert(notification_id.clone(), state);
                }
                jobs.push(job);
            } else if let Some(tool) = parse_tool_row(row)? {
                open_tools.push(tool);
            }
        }
        let running_notifications: Vec<MessageId> = jobs
            .iter()
            .filter(|job| job.status == JobStatus::Running)
            .filter_map(|job| job.notification_id.clone())
            .collect();
        if !jobs.is_empty() || !open_tools.is_empty() {
            let engine = self.engine();
            let _ = engine.apply_recovery_with_notification_states(
                &ctx.bot_id,
                &ctx.thread_id,
                &jobs,
                &open_tools,
                &notification_states,
            );
            reenqueue_terminal_pending(self, ctx, &running_notifications);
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

    fn background_thread(&self, thread_id: &ThreadId) -> Vec<ToolCallId> {
        self.engine().background_thread(thread_id).backgrounded
    }

    fn cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        self.engine().cancel_thread_jobs(thread_id, reason, wake)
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

fn reenqueue_terminal_pending(
    runtime: &ToolRuntime,
    ctx: &RestoreCtx,
    running_notifications: &[MessageId],
) {
    let engine = runtime.engine();
    let host = runtime.dispatch_env().hook_host.as_ref();
    for record in engine.pending_notifications() {
        if running_notifications.contains(&record.inbox_id) {
            // Without an injected host (unit tests) keep the raw pending recipe;
            // with kernel wiring, thread recovery enqueues a wake=false synthetic
            // cancellation notification, so confirm admission here.
            if host.is_some() {
                let _ = engine.mark_notification_admitted(&record.inbox_id);
            }
            continue;
        }
        let Some(host) = host else {
            continue;
        };
        let Some(item) = record.item.clone() else {
            continue;
        };
        if host
            .wake_thread(&ctx.thread_id, WakeInput::new(item))
            .is_ok()
        {
            let _ = engine.mark_notification_admitted(&record.inbox_id);
        }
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
