//! Core execution ledger row helpers shared by codec/query/graph/rebuild.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/plugins.md

use crate::error::StorageError;
use crate::json;
use agos_domain::{
    CoreHookExecution, CoreHookOutcome, CoreHookOwner, CoreHookScope, CoreHookStage,
    CoreThreadState, JsonValue, MessageId, ThreadId,
};
use rusqlite::{Connection, OptionalExtension, params};

/// Load and validate one thread's core-owned structured state row.
pub(crate) fn load_thread_core_state(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<CoreThreadState, StorageError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT core_state_json FROM thread_core_state WHERE thread_id = ?1",
            params![thread_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Ok(CoreThreadState::new());
    };
    let value = json::parse(&raw).map_err(|error| {
        StorageError::corrupt(
            Some(thread_id),
            None,
            format!("invalid thread_core_state json: {error}"),
        )
    })?;
    crate::codec::decode_core_thread_state_value(&value).map_err(|error| {
        StorageError::corrupt(
            Some(thread_id),
            None,
            format!("invalid thread_core_state record: {error}"),
        )
    })
}

/// Load and decode all ledger rows for one thread in canonical order.
pub(crate) fn load_thread_core_ledger(
    conn: &Connection,
    thread_id: &ThreadId,
) -> Result<Vec<CoreHookExecution>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json
         FROM thread_hook_ledger WHERE thread_id = ?1
         ORDER BY scope_kind ASC, scope_id ASC, owner_kind ASC, owner_id ASC, stage ASC, occurrence ASC",
    )?;
    let rows = stmt.query_map(params![thread_id.as_str()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, i64>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, String>(7)?,
        ))
    })?;
    let mut records = Vec::new();
    for row in rows {
        let (
            scope_kind,
            scope_id,
            owner_kind,
            owner_id,
            stage,
            occurrence,
            outcome,
            block_ids_json,
        ) = row?;
        records.push(decode_ledger_row(
            thread_id,
            &scope_kind,
            &scope_id,
            &owner_kind,
            &owner_id,
            &stage,
            occurrence,
            &outcome,
            &block_ids_json,
        )?);
    }
    Ok(records)
}

/// Decode one `thread_hook_ledger` row into a validated ledger record.
#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_ledger_row(
    thread_id: &ThreadId,
    scope_kind: &str,
    scope_id: &str,
    owner_kind: &str,
    owner_id: &str,
    stage: &str,
    occurrence: i64,
    outcome: &str,
    block_ids_json: &str,
) -> Result<CoreHookExecution, StorageError> {
    let corrupt = |message: String| StorageError::corrupt(Some(thread_id), None, message);
    let scope = CoreHookScope::from_columns(scope_kind, scope_id).map_err(corrupt)?;
    let owner = CoreHookOwner::from_columns(owner_kind, owner_id)
        .map_err(|error| corrupt(format!("invalid thread_hook_ledger owner: {error}")))?;
    let stage = CoreHookStage::parse(stage)
        .ok_or_else(|| corrupt(format!("invalid ledger stage {stage:?}")))?;
    let occurrence = u32::try_from(occurrence)
        .map_err(|_| corrupt("invalid thread_hook_ledger occurrence".to_owned()))?;
    let outcome = CoreHookOutcome::parse(outcome)
        .ok_or_else(|| corrupt(format!("invalid ledger outcome {outcome:?}")))?;
    let block_ids = decode_block_ids(thread_id, block_ids_json)?;
    CoreHookExecution::new(scope, owner, stage, occurrence, outcome, block_ids)
        .map_err(|error| corrupt(format!("invalid thread_hook_ledger record: {error}")))
}

fn decode_block_ids(
    thread_id: &ThreadId,
    block_ids_json: &str,
) -> Result<Vec<MessageId>, StorageError> {
    let corrupt = |message: String| StorageError::corrupt(Some(thread_id), None, message);
    let block_value = json::parse(block_ids_json).map_err(|error| {
        corrupt(format!(
            "invalid thread_hook_ledger block_ids json: {error}"
        ))
    })?;
    let JsonValue::Array(items) = block_value else {
        return Err(corrupt(
            "thread_hook_ledger block_ids must be an array".to_owned(),
        ));
    };
    let mut block_ids = Vec::with_capacity(items.len());
    for item in items {
        let JsonValue::String(id) = item else {
            return Err(corrupt(
                "thread_hook_ledger block_ids items must be strings".to_owned(),
            ));
        };
        block_ids.push(
            MessageId::parse(&id).map_err(|error| {
                corrupt(format!("invalid thread_hook_ledger block id: {error}"))
            })?,
        );
    }
    Ok(block_ids)
}

/// Encode `block_ids` as the canonical JSON array stored in the row.
pub(crate) fn encode_ledger_block_ids(block_ids: &[MessageId]) -> Result<String, StorageError> {
    json::to_string(&JsonValue::Array(
        block_ids
            .iter()
            .map(|id| JsonValue::String(id.as_str().to_owned()))
            .collect(),
    ))
}

/// Return the first dangling scope target or block reference problem for a
/// ledger record, if any.
pub(crate) fn ledger_target_problem(
    conn: &Connection,
    thread_id: &ThreadId,
    record: &CoreHookExecution,
) -> Result<Option<String>, StorageError> {
    if let Some(target) = match &record.scope {
        CoreHookScope::Thread => None,
        CoreHookScope::RootTurn { trigger_message_id } => Some(trigger_message_id),
        CoreHookScope::Message { message_id } => Some(message_id),
    } && !crate::projection::logical_message_exists(conn, thread_id, target)?
    {
        return Ok(Some(format!(
            "thread.hook_executed scope target {target} is not in thread {thread_id} logical history"
        )));
    }
    for block_id in &record.block_ids {
        if !crate::projection::logical_message_exists(conn, thread_id, block_id)? {
            return Ok(Some(format!(
                "thread.hook_executed block reference {block_id} is not in thread {thread_id} logical history"
            )));
        }
    }
    Ok(None)
}

/// Return the first dangling core-state target problem, if any.
pub(crate) fn core_state_target_problem(
    conn: &Connection,
    thread_id: &ThreadId,
    state: &CoreThreadState,
) -> Result<Option<String>, StorageError> {
    for (user_message, context_message) in &state.error_context_attached {
        for target in [user_message, context_message] {
            if !crate::projection::logical_message_exists(conn, thread_id, target)? {
                return Ok(Some(format!(
                    "thread.core_state_updated target {target} is not in thread {thread_id} logical history"
                )));
            }
        }
    }
    for trigger in state.restart_recovery.keys() {
        if !crate::projection::logical_message_exists(conn, thread_id, trigger)? {
            return Ok(Some(format!(
                "thread.core_state_updated recovery trigger {trigger} is not in thread {thread_id} logical history"
            )));
        }
    }
    Ok(None)
}

/// Validate core-state scope targets against one thread's logical history.
pub(crate) fn validate_core_state_targets(
    conn: &Connection,
    thread_id: &ThreadId,
    state: &CoreThreadState,
) -> Result<(), StorageError> {
    state
        .validate()
        .map_err(|error| StorageError::corrupt(Some(thread_id), None, error))?;
    if let Some(problem) = core_state_target_problem(conn, thread_id, state)? {
        return Err(StorageError::corrupt(Some(thread_id), None, problem));
    }
    Ok(())
}

/// Validate ledger records and core-state targets for one thread.
pub(crate) fn validate_thread_core_targets(
    conn: &Connection,
    thread_id: &ThreadId,
    ledger: &[CoreHookExecution],
    state: &CoreThreadState,
) -> Result<(), StorageError> {
    for record in ledger {
        record
            .validate()
            .map_err(|error| StorageError::corrupt(Some(thread_id), None, error))?;
        if let Some(problem) = ledger_target_problem(conn, thread_id, record)? {
            return Err(StorageError::corrupt(Some(thread_id), None, problem));
        }
    }
    validate_core_state_targets(conn, thread_id, state)
}

/// Return the fork-init validation problem for one ledger record, if any.
pub(crate) fn fork_init_ledger_error(record: &CoreHookExecution) -> Option<String> {
    if !matches!(record.scope, CoreHookScope::Thread) {
        return Some("fork init ledger records must use Thread scope".to_owned());
    }
    if !record.stage.allowed_in_fork_init() {
        return Some(format!(
            "fork init cannot carry ledger stage {}",
            record.stage.as_str()
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{DeterministicIdGenerator, IdGenerator, ThreadId};

    fn thread_id() -> ThreadId {
        ThreadId::parse("thr_018f0000-0000-7000-8000-000000000001").unwrap()
    }

    fn row(record: &CoreHookExecution) -> (String, String, String, String, i64, String, String) {
        let (scope_kind, scope_id) = record.scope.columns();
        let (owner_kind, owner_id) = record.owner.columns();
        (
            scope_kind.to_owned(),
            scope_id.to_owned(),
            owner_kind.to_owned(),
            owner_id.to_owned(),
            i64::from(record.occurrence),
            record.outcome.as_str().to_owned(),
            encode_ledger_block_ids(&record.block_ids).unwrap(),
        )
    }

    fn roundtrip(record: CoreHookExecution) {
        let tid = thread_id();
        let (scope_kind, scope_id, owner_kind, owner_id, occurrence, outcome, block_ids) =
            row(&record);
        let decoded = decode_ledger_row(
            &tid,
            &scope_kind,
            &scope_id,
            &owner_kind,
            &owner_id,
            record.stage.as_str(),
            occurrence,
            &outcome,
            &block_ids,
        )
        .expect("valid row decodes");
        assert_eq!(decoded, record);
    }

    #[test]
    fn inv_plg_6_inv_pers_12_ledger_rows_roundtrip_all_stages_scopes_owners_outcomes() {
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let trigger = ids.next_message_id();
        let message = ids.next_message_id();
        let block = ids.next_message_id();
        let plugin = || CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        };
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::Thread,
                CoreHookOwner::Core {
                    stage: CoreHookStage::ThreadInit,
                },
                CoreHookStage::ThreadInit,
                0,
                CoreHookOutcome::Appended,
                vec![block.clone()],
            )
            .unwrap(),
        );
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::Thread,
                plugin(),
                CoreHookStage::ForkInit,
                0,
                CoreHookOutcome::Empty,
                vec![],
            )
            .unwrap(),
        );
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::RootTurn {
                    trigger_message_id: trigger.clone(),
                },
                plugin(),
                CoreHookStage::FirstModelRequest,
                0,
                CoreHookOutcome::Empty,
                vec![],
            )
            .unwrap(),
        );
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::RootTurn {
                    trigger_message_id: trigger.clone(),
                },
                CoreHookOwner::Core {
                    stage: CoreHookStage::RestartRecovery,
                },
                CoreHookStage::RestartRecovery,
                3,
                CoreHookOutcome::Failed,
                vec![],
            )
            .unwrap(),
        );
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::RootTurn {
                    trigger_message_id: trigger,
                },
                plugin(),
                CoreHookStage::TurnSettled,
                0,
                CoreHookOutcome::Observed,
                vec![],
            )
            .unwrap(),
        );
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::Thread,
                plugin(),
                CoreHookStage::ThreadClosed,
                0,
                CoreHookOutcome::Observed,
                vec![],
            )
            .unwrap(),
        );
        roundtrip(
            CoreHookExecution::new(
                CoreHookScope::Message {
                    message_id: message,
                },
                plugin(),
                CoreHookStage::InboxDelivered,
                0,
                CoreHookOutcome::Observed,
                vec![],
            )
            .unwrap(),
        );
        assert_eq!(
            CoreHookOutcome::parse("gate_proceed"),
            Some(CoreHookOutcome::GateProceed)
        );
        assert_eq!(
            CoreHookOutcome::parse("gate_pending"),
            Some(CoreHookOutcome::GatePending)
        );
        assert_eq!(CoreHookOutcome::parse("bogus"), None);
    }

    #[test]
    fn inv_plg_6_inv_pers_12_ledger_row_decode_rejects_invalid_tokens() {
        let tid = thread_id();
        let valid = |stage, outcome, block| {
            decode_ledger_row(
                &tid, "thread", "", "plugin", "probe", stage, 0, outcome, block,
            )
        };
        assert!(valid("thread_init", "empty", "[]").is_ok());
        for (scope_kind, scope_id) in [
            ("bogus", ""),
            ("thread", "not-empty"),
            ("root_turn", "bad"),
            ("message", "bad"),
        ] {
            assert!(
                decode_ledger_row(
                    &tid,
                    scope_kind,
                    scope_id,
                    "plugin",
                    "probe",
                    "thread_init",
                    0,
                    "empty",
                    "[]"
                )
                .is_err()
            );
        }
        for (owner_kind, owner_id) in [("bogus", "probe"), ("plugin", "bad id"), ("core", "bogus")]
        {
            assert!(
                decode_ledger_row(
                    &tid,
                    "thread",
                    "",
                    owner_kind,
                    owner_id,
                    "thread_init",
                    0,
                    "empty",
                    "[]"
                )
                .is_err()
            );
        }
        assert!(valid("bogus", "empty", "[]").is_err());
        assert!(valid("thread_init", "bogus", "[]").is_err());
        assert!(
            decode_ledger_row(
                &tid,
                "thread",
                "",
                "plugin",
                "probe",
                "thread_init",
                -1,
                "empty",
                "[]"
            )
            .is_err()
        );
        assert!(valid("thread_init", "empty", "{}").is_err());
        assert!(valid("thread_init", "empty", "[1]").is_err());
        assert!(valid("thread_init", "empty", "[\"bad\"]").is_err());
    }
}
