//! Storage-backed ports for the tools bundle and the kernel event sink.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/tools.md

use agos_domain::{BotId, JsonValue, ThreadId};
use agos_kernel::Kernel;
use agos_storage::{IdempotencyWrite, StorageHandle};
use agos_thread::{HookHost, LifecycleState, ToolError, ToolExecution, WakeInput};
use agos_tools::{
    CachedToolOutcome, HookLedgerRow, HookLedgerSource, IdempotencyRecord, ToolEmission,
    ToolEngine, ToolEngineSink, ToolIdempotencyGuard, ToolThreadService,
};
use std::sync::{Arc, Mutex, Weak};

fn encode_outcome(outcome: &CachedToolOutcome) -> Result<String, ToolError> {
    let value = match outcome {
        CachedToolOutcome::Completed(execution) => {
            let result = match &execution.result {
                Some(result) => serde_json::to_value(result).map_err(|error| {
                    ToolError::new(format!("failed to encode tool result: {error}"))
                })?,
                None => serde_json::Value::Null,
            };
            serde_json::json!({
                "status": "completed",
                "content": execution.content,
                "result": result,
                "is_error": execution.is_error,
            })
        }
        CachedToolOutcome::Failed(error) => serde_json::json!({
            "status": "failed",
            "message": error.message,
            "agos_code": error.agos_code,
        }),
    };
    serde_json::to_string(&value)
        .map_err(|error| ToolError::new(format!("failed to encode tool outcome: {error}")))
}

fn decode_outcome(text: &str) -> Result<CachedToolOutcome, ToolError> {
    let value: serde_json::Value = serde_json::from_str(text)
        .map_err(|error| ToolError::new(format!("invalid persisted tool outcome: {error}")))?;
    match value.get("status").and_then(serde_json::Value::as_str) {
        Some("completed") => {
            let content = value
                .get("content")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| ToolError::new("persisted tool outcome missing content"))?
                .to_owned();
            let result = match value.get("result") {
                Some(serde_json::Value::Null) | None => None,
                Some(result) => Some(serde_json::from_value::<JsonValue>(result.clone()).map_err(
                    |error| ToolError::new(format!("invalid persisted tool result: {error}")),
                )?),
            };
            let is_error = value
                .get("is_error")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            Ok(CachedToolOutcome::Completed(ToolExecution {
                content,
                result,
                is_error,
            }))
        }
        Some("failed") => {
            let message = value
                .get("message")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| ToolError::new("persisted tool error missing message"))?
                .to_owned();
            let agos_code = value
                .get("agos_code")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            Ok(CachedToolOutcome::Failed(ToolError { message, agos_code }))
        }
        _ => Err(ToolError::new("persisted tool outcome has unknown status")),
    }
}

/// Persistent idempotency guard backed by the storage auxiliary table.
pub struct StorageIdempotencyGuard {
    handle: StorageHandle,
}

impl StorageIdempotencyGuard {
    /// Construct a guard over shared storage.
    pub fn new(handle: StorageHandle) -> Self {
        Self { handle }
    }
}

impl ToolIdempotencyGuard for StorageIdempotencyGuard {
    fn lookup(&self, bot_id: &BotId, key: &str) -> Result<Option<IdempotencyRecord>, ToolError> {
        let record = self
            .handle
            .idempotency_lookup(bot_id, key)
            .map_err(|error| ToolError::new(format!("idempotency lookup failed: {error}")))?;
        match record {
            Some(record) => Ok(Some(IdempotencyRecord {
                tool_name: record.tool_name,
                canonical_arguments: record.canonical_arguments,
                outcome: decode_outcome(&record.outcome_json)?,
            })),
            None => Ok(None),
        }
    }

    fn record(
        &self,
        bot_id: &BotId,
        key: &str,
        record: IdempotencyRecord,
    ) -> Result<(), ToolError> {
        let outcome = encode_outcome(&record.outcome)?;
        match self
            .handle
            .put_idempotency(
                bot_id,
                key,
                &record.tool_name,
                &record.canonical_arguments,
                &outcome,
            )
            .map_err(|error| ToolError::new(format!("idempotency record failed: {error}")))?
        {
            IdempotencyWrite::Inserted | IdempotencyWrite::Unchanged => Ok(()),
            IdempotencyWrite::Conflict => Err(ToolError::new(format!(
                "idempotency key {key:?} conflicts with an existing tool result"
            ))
            .with_code(agos_tools::codes::IDEMPOTENCY_CONFLICT)),
        }
    }
}

/// Read-only hook ledger source over persisted projections.
pub struct StorageHookLedger {
    handle: StorageHandle,
}

impl StorageHookLedger {
    /// Construct a ledger source over shared storage.
    pub fn new(handle: StorageHandle) -> Self {
        Self { handle }
    }
}

impl HookLedgerSource for StorageHookLedger {
    fn load_rows(
        &self,
        bot: &BotId,
        thread: &ThreadId,
        extension: &str,
    ) -> Result<Vec<HookLedgerRow>, ToolError> {
        if extension != "agos-tools" {
            return Ok(Vec::new());
        }
        let rows = self
            .handle
            .tool_ledger_rows(bot, thread)
            .map_err(|error| ToolError::new(format!("hook ledger load failed: {error}")))?;
        Ok(rows
            .into_iter()
            .map(|row| HookLedgerRow {
                extension: extension.to_owned(),
                key: row.key,
                payload: row.payload,
            })
            .collect())
    }
}

/// Deferred kernel handle for optional read-only thread queries.
#[derive(Default)]
pub struct DeferredThreadService {
    kernel: Mutex<Option<Weak<Kernel>>>,
}

impl DeferredThreadService {
    /// Construct an unbound service; bind it after kernel assembly.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Bind the assembled kernel.
    pub fn bind(&self, kernel: &Arc<Kernel>) {
        *self
            .kernel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::downgrade(kernel));
    }

    fn with_kernel<T>(&self, f: impl FnOnce(&Kernel) -> T) -> Option<T> {
        let guard = self
            .kernel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let kernel = guard.as_ref()?.upgrade()?;
        Some(f(&kernel))
    }
}

impl ToolThreadService for DeferredThreadService {
    fn parent_of(&self, thread_id: &ThreadId) -> Option<ThreadId> {
        self.with_kernel(|kernel| {
            kernel
                .get_thread(thread_id)
                .ok()
                .and_then(|info| info.parent_thread_id)
        })
        .flatten()
    }

    fn is_terminal(&self, thread_id: &ThreadId) -> bool {
        self.with_kernel(|kernel| {
            kernel
                .get_thread(thread_id)
                .map(|info| info.lifecycle != LifecycleState::Active)
                .unwrap_or(true)
        })
        .unwrap_or(true)
    }
}

/// Kernel-backed synchronous emission sink for the tools engine.
pub struct ToolKernelSink {
    host: Arc<dyn HookHost>,
    engine: ToolEngine,
}

impl ToolKernelSink {
    /// Construct a sink routing emissions through the kernel host port.
    pub fn new(host: Arc<dyn HookHost>, engine: ToolEngine) -> Self {
        Self { host, engine }
    }
}

impl ToolEngineSink for ToolKernelSink {
    fn emit(&self, emission: ToolEmission) {
        match emission {
            ToolEmission::Event {
                thread_id, payload, ..
            } => {
                let _ = self.host.publish_extension_event(&thread_id, payload);
            }
            ToolEmission::Notification {
                thread_id, item, ..
            } => {
                if self
                    .host
                    .wake_thread(&thread_id, WakeInput::new(item.clone()))
                    .is_ok()
                {
                    let _ = self.engine.mark_notification_admitted(&item.id);
                }
            }
        }
    }
}
