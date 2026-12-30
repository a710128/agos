//! L2 composition-root wiring for model drivers, `agos-tools`, and read-only
//! storage adapters.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/models.md,
//! docs/architecture/tools.md, docs/architecture/repository.md
//!
//! The composition root uniquely constructs the neutral `ModelDriver`
//! (`ModelDriverConfig::Mock` from the M2 script or `ModelDriverConfig::Rig`
//! from programmatic `RigModelConfig`) and injects it through the kernel
//! public `KernelConfig`/server ports path into `ThreadDeps`; Mock and Rig
//! share that same injection path, while real provider network calls remain an
//! M4 boundary. `agos-tools` never touches storage; the composition root also
//! adapts read-only storage queries to the tool idempotency port and the
//! generic extension ledger port, then injects the runtime/hooks into the L1
//! kernel via its public builder API.

use std::sync::Arc;

use agos_domain::{BotId, ThreadId, ToolCallId};
use agos_kernel::{HookLedgerRow, HookLedgerSource};
use agos_model::{MockDriver, MockScript, ModelDriver};
use agos_model_rig::{RigConfigError, RigModelConfig, RigModelDriver};
use agos_storage::{BackgroundJobQuery, BackgroundJobRecord, Storage};
use agos_tools::{
    IdempotencyCheck, JobLedgerRecord, PersistedToolCall, ToolIdempotencyGuard, ToolRegistry,
    ToolRuntime, evaluate_idempotency,
};
use serde_json::Value;

/// Read-only storage adapter for the `agos-tools` idempotency guard.
struct StorageIdempotencyGuard {
    storage: Arc<Storage>,
}

impl StorageIdempotencyGuard {
    fn new(storage: Arc<Storage>) -> Self {
        Self { storage }
    }
}

impl ToolIdempotencyGuard for StorageIdempotencyGuard {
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

/// Read-only storage adapter for the generic extension ledger port.
struct StorageHookLedgerSource {
    storage: Arc<Storage>,
}

impl StorageHookLedgerSource {
    fn new(storage: Arc<Storage>) -> Self {
        Self { storage }
    }
}

impl HookLedgerSource for StorageHookLedgerSource {
    fn ledger_rows(&self, thread_id: &ThreadId) -> Vec<HookLedgerRow> {
        let query = BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            ..BackgroundJobQuery::default()
        };
        self.storage
            .background_jobs(&query)
            .unwrap_or_default()
            .iter()
            .map(|record| job_ledger_from_storage(record).to_ledger_row())
            .collect()
    }
}

fn job_ledger_from_storage(record: &BackgroundJobRecord) -> JobLedgerRecord {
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

/// Model driver selection owned by the L2 composition root.
///
/// M2 server configuration always selects the deterministic Mock script.
/// Real provider configuration remains an M4 boundary: callers may construct
/// a [`ModelDriverConfig::Rig`] programmatically through
/// [`build_model_driver`] and inject the returned driver via the kernel public
/// builder or the server's injected ports without adding new config keys.
#[derive(Debug, Clone)]
pub enum ModelDriverConfig {
    /// Deterministic strict Mock driver from a parsed Mock script.
    Mock {
        /// Parsed Mock script consumed by the driver.
        script: MockScript,
    },
    /// Rig-backed real provider driver configuration.
    Rig(RigModelConfig),
}

/// Construct the concrete `ModelDriver` in the L2 composition root.
pub fn build_model_driver(
    config: ModelDriverConfig,
) -> Result<Arc<dyn ModelDriver>, RigConfigError> {
    match config {
        ModelDriverConfig::Mock { script } => Ok(Arc::new(MockDriver::new(script))),
        ModelDriverConfig::Rig(config) => {
            Ok(Arc::new(RigModelDriver::new(config)?) as Arc<dyn ModelDriver>)
        }
    }
}

/// Construct the production Mock driver for server startup.
pub(crate) fn mock_model_driver(script: MockScript) -> Arc<dyn ModelDriver> {
    build_model_driver(ModelDriverConfig::Mock { script })
        .expect("constructing the deterministic Mock driver cannot fail")
}

/// Construct the production tool runtime with the empty default registry.
pub(crate) fn tool_runtime(storage: &Storage) -> ToolRuntime {
    let guard = Arc::new(StorageIdempotencyGuard::new(Arc::new(storage.clone())));
    ToolRuntime::new(ToolRegistry::new(), guard)
}

/// Construct the read-only extension ledger source over storage.
pub(crate) fn ledger_source(storage: &Storage) -> Arc<dyn HookLedgerSource> {
    Arc::new(StorageHookLedgerSource::new(Arc::new(storage.clone())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{
        BotId, JobStatus, JobType, MessageId, NotificationState, ThreadId, Timestamp, ToolCallId,
        TurnId,
    };
    use agos_tools::JobLedgerRecord;

    #[test]
    fn production_storage_adapters_match_tool_ledger_mapping_and_fresh_idempotency() {
        // INV-REPO-7, INV-TOOL-1: the L2 composition-root adapters keep the
        // same neutral job-ledger mapping as kernel fixtures and delegate
        // fresh idempotency checks through the read-only storage guard.
        let record = BackgroundJobRecord {
            job_id: ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("job id"),
            bot_id: BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5a").expect("bot id"),
            thread_id: ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
                .expect("thread id"),
            call_id: ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d")
                .expect("call id"),
            turn_id: TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("turn id"),
            reply_message_id: MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
                .expect("reply message id"),
            job_started_seq: 7,
            tool_name: "fake_shell".to_owned(),
            job_type: JobType::Shell,
            description: Some("build".to_owned()),
            input_json: r#"{"command":"echo hi"}"#.to_owned(),
            child_thread_id: None,
            status: JobStatus::Completed,
            background: true,
            notification_id: Some(
                MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f")
                    .expect("notification id"),
            ),
            notification_state: NotificationState::Delivered,
            result_json: Some(r#"{"status":"completed","output":"hi"}"#.to_owned()),
            output_json: Some(r#""hi""#.to_owned()),
            error_json: None,
            timeout: Some(false),
            started_at: Timestamp::from_unix_millis(1_700_000_000_000),
            completed_at: Some(Timestamp::from_unix_millis(1_700_000_000_010)),
        };
        let mapped = job_ledger_from_storage(&record);
        let row = mapped.to_ledger_row();
        assert_eq!(row.kind, agos_tools::JOB_LEDGER_KIND);
        assert_eq!(
            row.payload,
            serde_json::json!({
                "job_id": record.job_id.to_string(),
                "bot_id": record.bot_id.to_string(),
                "thread_id": record.thread_id.to_string(),
                "call_id": record.call_id.to_string(),
                "turn_id": record.turn_id.to_string(),
                "reply_message_id": record.reply_message_id.to_string(),
                "job_started_seq": record.job_started_seq,
                "tool_name": "fake_shell",
                "job_type": "shell",
                "description": "build",
                "input_json": "{\"command\":\"echo hi\"}",
                "child_thread_id": null,
                "status": "completed",
                "background": true,
                "notification_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
                "notification_state": "delivered",
                "result_json": "{\"status\":\"completed\",\"output\":\"hi\"}",
                "output_json": "\"hi\"",
                "error_json": null,
                "timeout": false,
                "started_at": 1_700_000_000_000_u64,
                "completed_at": 1_700_000_000_010_u64,
            })
        );
        let roundtrip = JobLedgerRecord::from_ledger_row(&row)
            .expect("ledger row must round-trip through the tools-side reader");
        assert_eq!(roundtrip.to_ledger_row().payload, row.payload);

        let storage = Storage::open_in_memory().expect("storage");
        let guard = StorageIdempotencyGuard::new(Arc::new(storage.clone()));
        assert_eq!(
            guard.prepare(
                &record.call_id,
                &record.bot_id,
                "fresh-key",
                "missing_tool",
                &serde_json::json!({})
            ),
            IdempotencyCheck::Fresh
        );
        let source = StorageHookLedgerSource::new(Arc::new(storage));
        assert!(source.ledger_rows(&record.thread_id).is_empty());
    }
}
