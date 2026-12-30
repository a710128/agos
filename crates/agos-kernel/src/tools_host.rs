//! Thin kernel-side adapters for the `agos-tools` ports.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/tools.md
//!
//! The kernel implements the read-only idempotency guard and read-only
//! extension ledger queries over storage; it never reimplements concrete tool,
//! Job, wait, or subagent semantics.

use std::sync::Arc;

use agos_domain::{BotId, ThreadId, ToolCallId};
use agos_storage::{BackgroundJobQuery, BackgroundJobRecord, Storage};
use agos_thread::HookLedgerRow;
use agos_tools::{IdempotencyCheck, JobLedgerRecord, PersistedToolCall, evaluate_idempotency};
use serde_json::{Value, json};

/// Read-only storage adapter for the `agos-tools` idempotency guard.
pub(crate) struct StorageIdempotencyGuard {
    storage: Arc<Storage>,
}

impl StorageIdempotencyGuard {
    pub(crate) fn new(storage: Arc<Storage>) -> Self {
        Self { storage }
    }
}

impl agos_tools::ToolIdempotencyGuard for StorageIdempotencyGuard {
    fn prepare(
        &self,
        call_id: &ToolCallId,
        bot_id: &BotId,
        idempotency_key: &str,
        tool_name: &str,
        input: &Value,
    ) -> IdempotencyCheck {
        let record = match self
            .storage
            .find_tool_call_by_idempotency(bot_id, idempotency_key)
        {
            Ok(record) => record,
            Err(error) => {
                return IdempotencyCheck::Conflict(format!("idempotency check failed: {error}"));
            }
        };
        let Some(record) = record else {
            return IdempotencyCheck::Fresh;
        };
        // The current call's own `tool.call.started` row may already be
        // persisted asynchronously; it must not conflict with itself.
        if record.call_id == *call_id {
            return IdempotencyCheck::Fresh;
        }
        let parsed_input = record.input().unwrap_or(Value::Null);
        let persisted = PersistedToolCall {
            call_id: record.call_id.clone(),
            tool_name: record.tool_name.clone(),
            input: parsed_input,
            status: record.status,
            result: record.result().ok().flatten(),
            error: record.error().ok().flatten(),
        };
        evaluate_idempotency(Some(&persisted), tool_name, input)
    }
}

/// Convert a storage Job ledger row into the storage-neutral tools record.
pub(crate) fn job_ledger_from_storage(record: &BackgroundJobRecord) -> JobLedgerRecord {
    JobLedgerRecord {
        job_id: record.job_id.clone(),
        bot_id: record.bot_id.clone(),
        thread_id: record.thread_id.clone(),
        call_id: record.call_id.clone(),
        turn_id: record.turn_id.clone(),
        reply_message_id: record.reply_message_id.clone(),
        job_started_seq: record.job_started_seq,
        tool_name: record.tool_name.clone(),
        job_type: record.job_type,
        description: record.description.clone(),
        input_json: record.input_json.clone(),
        child_thread_id: record.child_thread_id.clone(),
        status: record.status,
        background: record.background,
        notification_id: record.notification_id.clone(),
        notification_state: record.notification_state,
        result_json: record.result_json.clone(),
        output_json: record.output_json.clone(),
        error_json: record.error_json.clone(),
        timeout: record.timeout,
        started_at: record.started_at,
        completed_at: record.completed_at,
    }
}

/// Serialize one storage Job ledger row into the opaque extension ledger JSON
/// shape consumed by `agos-tools`.
pub(crate) fn job_ledger_payload(record: &BackgroundJobRecord) -> Value {
    json!({
        "job_id": record.job_id.to_string(),
        "bot_id": record.bot_id.to_string(),
        "thread_id": record.thread_id.to_string(),
        "call_id": record.call_id.to_string(),
        "turn_id": record.turn_id.to_string(),
        "reply_message_id": record.reply_message_id.to_string(),
        "job_started_seq": record.job_started_seq,
        "tool_name": record.tool_name,
        "job_type": record.job_type.as_str(),
        "description": record.description,
        "input_json": record.input_json,
        "child_thread_id": record.child_thread_id.as_ref().map(ToString::to_string),
        "status": record.status.as_str(),
        "background": record.background,
        "notification_id": record.notification_id.as_ref().map(ToString::to_string),
        "notification_state": record.notification_state.as_str(),
        "result_json": record.result_json,
        "output_json": record.output_json,
        "error_json": record.error_json,
        "timeout": record.timeout,
        "started_at": record.started_at.as_unix_millis(),
        "completed_at": record.completed_at.map(|ts| ts.as_unix_millis()),
    })
}

/// Implement the generic read-only extension ledger query over storage.
pub(crate) fn extension_ledger_rows(storage: &Storage, thread_id: &ThreadId) -> Vec<HookLedgerRow> {
    let query = BackgroundJobQuery {
        thread_id: Some(thread_id.clone()),
        ..BackgroundJobQuery::default()
    };
    storage
        .background_jobs(&query)
        .unwrap_or_default()
        .into_iter()
        .map(|record| HookLedgerRow {
            kind: agos_tools::JOB_LEDGER_KIND.to_owned(),
            payload: job_ledger_payload(&record),
        })
        .collect()
}
