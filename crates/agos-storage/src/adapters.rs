//! Auxiliary storage adapters: idempotency cache and tool restore ledger rows.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use crate::query::{background_jobs_query_conn, tool_calls_query_conn};
use crate::store::StorageHandle;
use crate::view::{BackgroundJobQuery, ToolCallQuery, ToolCallStatus};
use agos_domain::{BotId, JobStatus, JobType, JsonValue, ThreadId};
use std::collections::BTreeMap;

/// Persisted idempotency record compatible with the tools guard adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredIdempotencyRecord {
    /// First tool that executed under this key.
    pub tool_name: String,
    /// Canonical JSON arguments text.
    pub canonical_arguments: String,
    /// Server-encoded cached outcome JSON.
    pub outcome_json: String,
}

/// Result of inserting one idempotency record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdempotencyWrite {
    /// A new record was inserted.
    Inserted,
    /// An identical record already exists.
    Unchanged,
    /// The key exists with different content.
    Conflict,
}

/// One synthesized opaque ledger row for extension restore.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredLedgerRow {
    /// Row key within the extension namespace.
    pub key: String,
    /// JSON payload interpreted by the server/tools adapter.
    pub payload: JsonValue,
}

fn put_string(map: &mut BTreeMap<String, JsonValue>, key: &str, value: &str) {
    map.insert(key.to_owned(), JsonValue::String(value.to_owned()));
}

fn put_opt_string(map: &mut BTreeMap<String, JsonValue>, key: &str, value: Option<&str>) {
    match value {
        Some(value) => put_string(map, key, value),
        None => {
            map.insert(key.to_owned(), JsonValue::Null);
        }
    }
}

fn state_str(state: crate::view::NotificationState) -> &'static str {
    use crate::view::NotificationState as S;
    match state {
        S::None => "none",
        S::Pending => "pending",
        S::Admitted => "admitted",
        S::Delivered => "delivered",
        S::Cancelled => "cancelled",
        S::ConsumedByWait => "consumed_by_wait",
    }
}

impl StorageHandle {
    /// Read one persisted idempotency record.
    pub fn idempotency_lookup(
        &self,
        bot_id: &BotId,
        key: &str,
    ) -> Result<Option<StoredIdempotencyRecord>, StorageError> {
        let conn = self.lock_conn()?;
        let record = conn
            .query_row(
                "SELECT tool_name, canonical_arguments, outcome_json
                 FROM tool_idempotency WHERE bot_id = ?1 AND idem_key = ?2",
                rusqlite::params![bot_id.as_str(), key],
                |row| {
                    Ok(StoredIdempotencyRecord {
                        tool_name: row.get(0)?,
                        canonical_arguments: row.get(1)?,
                        outcome_json: row.get(2)?,
                    })
                },
            )
            .optional_idempotency()?;
        Ok(record)
    }

    /// Insert one idempotency record; identical existing records are accepted.
    pub fn put_idempotency(
        &self,
        bot_id: &BotId,
        key: &str,
        tool_name: &str,
        canonical_arguments: &str,
        outcome_json: &str,
    ) -> Result<IdempotencyWrite, StorageError> {
        let conn = self.lock_conn()?;
        let existing: Option<(String, String, String)> = conn
            .query_row(
                "SELECT tool_name, canonical_arguments, outcome_json
                 FROM tool_idempotency WHERE bot_id = ?1 AND idem_key = ?2",
                rusqlite::params![bot_id.as_str(), key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional_idempotency()?;
        if let Some((old_tool, old_args, old_outcome)) = existing {
            if old_tool == tool_name
                && old_args == canonical_arguments
                && old_outcome == outcome_json
            {
                return Ok(IdempotencyWrite::Unchanged);
            }
            return Ok(IdempotencyWrite::Conflict);
        }
        conn.execute(
            "INSERT INTO tool_idempotency
             (bot_id, idem_key, tool_name, canonical_arguments, outcome_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                bot_id.as_str(),
                key,
                tool_name,
                canonical_arguments,
                outcome_json
            ],
        )?;
        Ok(IdempotencyWrite::Inserted)
    }

    /// Synthesize restore ledger rows for one Bot-owned Thread from projections.
    pub fn tool_ledger_rows(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
    ) -> Result<Vec<StoredLedgerRow>, StorageError> {
        let conn = self.lock_conn()?;
        let jobs = background_jobs_query_conn(
            &conn,
            &BackgroundJobQuery {
                thread_id: Some(thread_id.clone()),
                bot_id: Some(bot_id.clone()),
                ..BackgroundJobQuery::default()
            },
        )?;
        let tools = tool_calls_query_conn(
            &conn,
            &ToolCallQuery {
                thread_id: Some(thread_id.clone()),
                bot_id: Some(bot_id.clone()),
                status: Some(ToolCallStatus::Started),
                history_only: Some(false),
                ..ToolCallQuery::default()
            },
        )?;
        let mut rows = Vec::with_capacity(jobs.len() + tools.len());
        for job in jobs {
            let mut map = BTreeMap::new();
            put_string(&mut map, "kind", "job");
            put_string(&mut map, "job_id", job.job_id.as_str());
            put_string(&mut map, "call_id", job.call_id.as_str());
            put_string(&mut map, "turn_id", job.turn_id.as_str());
            put_string(&mut map, "reply_message_id", job.reply_message_id.as_str());
            put_string(&mut map, "tool_name", &job.tool_name);
            put_string(
                &mut map,
                "job_type",
                match job.job_type {
                    JobType::Shell => "shell",
                    JobType::Subagent => "subagent",
                },
            );
            put_string(
                &mut map,
                "status",
                match job.status {
                    JobStatus::Running => "running",
                    JobStatus::Completed => "completed",
                    JobStatus::Error => "error",
                    JobStatus::Cancelled => "cancelled",
                },
            );
            map.insert("background".to_owned(), JsonValue::Bool(job.background));
            put_opt_string(&mut map, "output", job.output.as_deref());
            put_opt_string(
                &mut map,
                "notification_id",
                job.notification_id.as_ref().map(|id| id.as_str()),
            );
            put_string(
                &mut map,
                "notification_state",
                state_str(job.notification_state),
            );
            let active = matches!(
                job.notification_state,
                crate::view::NotificationState::Pending | crate::view::NotificationState::Admitted
            );
            map.insert("notification_active".to_owned(), JsonValue::Bool(active));
            put_opt_string(
                &mut map,
                "child_thread_id",
                job.child_thread_id.as_ref().map(|id| id.as_str()),
            );
            rows.push(StoredLedgerRow {
                key: format!("job:{}", job.job_id),
                payload: JsonValue::Object(map),
            });
        }
        for tool in tools {
            let (Some(turn_id), Some(reply_message_id), Some(tool_name)) = (
                tool.turn_id.as_ref(),
                tool.reply_message_id.as_ref(),
                tool.tool_name.as_ref(),
            ) else {
                continue;
            };
            let mut map = BTreeMap::new();
            put_string(&mut map, "kind", "tool");
            put_string(&mut map, "call_id", tool.call_id.as_str());
            put_string(&mut map, "turn_id", turn_id.as_str());
            put_string(&mut map, "reply_message_id", reply_message_id.as_str());
            put_string(&mut map, "tool_name", tool_name);
            rows.push(StoredLedgerRow {
                key: format!("tool:{}", tool.call_id),
                payload: JsonValue::Object(map),
            });
        }
        Ok(rows)
    }
}

trait OptionalIdempotency<T> {
    fn optional_idempotency(self) -> Result<Option<T>, StorageError>;
}

impl<T> OptionalIdempotency<T> for Result<T, rusqlite::Error> {
    fn optional_idempotency(self) -> Result<Option<T>, StorageError> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(StorageError::from(error)),
        }
    }
}
