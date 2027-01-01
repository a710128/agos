//! Idempotency guard and read-only hook ledger ports with memory adapters.
//!
//! Spec: docs/architecture/tools.md

use crate::error;
use agos_domain::{BotId, JsonValue, ThreadId};
use agos_thread::{OpaqueRow, ToolError, ToolExecution};
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

/// Cached outcome of an idempotent tool call.
#[derive(Debug, Clone, PartialEq)]
pub enum CachedToolOutcome {
    /// Tool completed with a model-visible result (possibly `is_error`).
    Completed(ToolExecution),
    /// Tool dispatch failed with a tool error.
    Failed(ToolError),
}

/// Stored record for one `(bot_id, idempotency_key)` pair.
#[derive(Debug, Clone, PartialEq)]
pub struct IdempotencyRecord {
    /// Tool that first executed under this key.
    pub tool_name: String,
    /// Canonical JSON encoding of the validated arguments.
    pub canonical_arguments: String,
    /// Cached result or failure.
    pub outcome: CachedToolOutcome,
}

impl IdempotencyRecord {
    /// Construct a record for `tool_name` and `input`.
    pub fn new(
        tool_name: impl Into<String>,
        input: &JsonValue,
        outcome: CachedToolOutcome,
    ) -> Self {
        Self {
            tool_name: tool_name.into(),
            canonical_arguments: canonical_arguments(input),
            outcome,
        }
    }
}

/// Canonical deterministic JSON text used for idempotency comparison.
pub fn canonical_arguments(input: &JsonValue) -> String {
    serde_json::to_string(input).unwrap_or_else(|_| "null".to_owned())
}

/// Injected idempotency guard implemented by the composition root over storage.
///
/// `agos-tools` never touches storage types or SQL.
pub trait ToolIdempotencyGuard: Send + Sync {
    /// Look up an existing record for `(bot_id, key)`.
    fn lookup(&self, bot_id: &BotId, key: &str) -> Result<Option<IdempotencyRecord>, ToolError>;

    /// Persist a new record for `(bot_id, key)`.
    fn record(&self, bot_id: &BotId, key: &str, record: IdempotencyRecord)
    -> Result<(), ToolError>;
}

/// One opaque persisted row supplied by a read-only hook ledger source.
#[derive(Debug, Clone, PartialEq)]
pub struct HookLedgerRow {
    /// Extension namespace owning the row.
    pub extension: String,
    /// Row key within the namespace.
    pub key: String,
    /// Opaque JSON payload; `agos-tools` never interprets storage internals.
    pub payload: JsonValue,
}

impl From<OpaqueRow> for HookLedgerRow {
    fn from(row: OpaqueRow) -> Self {
        Self {
            extension: row.extension,
            key: row.key,
            payload: row.payload,
        }
    }
}

/// Read-only ledger port used by the tools extension during restore/query.
pub trait HookLedgerSource: Send + Sync {
    /// Load opaque rows for one extension namespace on one thread.
    fn load_rows(
        &self,
        bot: &BotId,
        thread: &ThreadId,
        extension: &str,
    ) -> Result<Vec<HookLedgerRow>, ToolError>;
}

/// In-memory idempotency guard for tests and local fixtures.
#[derive(Debug, Default)]
pub struct MemoryIdempotencyGuard {
    records: Mutex<BTreeMap<(BotId, String), IdempotencyRecord>>,
}

/// Alias for the in-memory idempotency guard.
pub type InMemoryIdempotencyGuard = MemoryIdempotencyGuard;

impl MemoryIdempotencyGuard {
    /// Construct an empty guard.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of stored records.
    pub fn len(&self) -> usize {
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Whether the guard has no stored records.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Snapshot all records sorted by `(bot_id, key)`.
    pub fn snapshot(&self) -> Vec<(BotId, String, IdempotencyRecord)> {
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|((bot, key), record)| (bot.clone(), key.clone(), record.clone()))
            .collect()
    }

    /// Remove all records.
    pub fn clear(&self) {
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

impl ToolIdempotencyGuard for MemoryIdempotencyGuard {
    fn lookup(&self, bot_id: &BotId, key: &str) -> Result<Option<IdempotencyRecord>, ToolError> {
        Ok(self
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(bot_id.clone(), key.to_owned()))
            .cloned())
    }

    fn record(
        &self,
        bot_id: &BotId,
        key: &str,
        record: IdempotencyRecord,
    ) -> Result<(), ToolError> {
        let mut records = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = (bot_id.clone(), key.to_owned());
        if let Some(existing) = records.get(&entry) {
            if existing == &record {
                return Ok(());
            }
            return Err(ToolError::new(format!(
                "idempotency key {key:?} conflicts with an existing tool result"
            ))
            .with_code(error::IDEMPOTENCY_CONFLICT));
        }
        records.insert(entry, record);
        Ok(())
    }
}

/// In-memory read-only hook ledger for tests.
#[derive(Debug, Default)]
pub struct MemoryHookLedger {
    rows: Mutex<BTreeMap<(BotId, ThreadId, String, String), JsonValue>>,
}

/// Alias for the in-memory hook ledger.
pub type InMemoryHookLedger = MemoryHookLedger;

impl MemoryHookLedger {
    /// Construct an empty ledger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or replace one opaque row.
    pub fn insert(
        &self,
        bot: &BotId,
        thread: &ThreadId,
        extension: impl Into<String>,
        key: impl Into<String>,
        payload: JsonValue,
    ) {
        self.rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                (bot.clone(), thread.clone(), extension.into(), key.into()),
                payload,
            );
    }

    /// Number of stored rows.
    pub fn len(&self) -> usize {
        self.rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Whether the ledger has no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl HookLedgerSource for MemoryHookLedger {
    fn load_rows(
        &self,
        bot: &BotId,
        thread: &ThreadId,
        extension: &str,
    ) -> Result<Vec<HookLedgerRow>, ToolError> {
        let rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(rows
            .iter()
            .filter(|((row_bot, row_thread, row_extension, _), _)| {
                row_bot == bot && row_thread == thread && row_extension == extension
            })
            .map(|((_, _, row_extension, key), payload)| HookLedgerRow {
                extension: row_extension.clone(),
                key: key.clone(),
                payload: payload.clone(),
            })
            .collect())
    }
}
