//! SQLite schema definition and explicit v0 schema-version initialization.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use rusqlite::Connection;

/// Current v0 storage schema version (P1a plugin ledger/core state schema).
pub const CURRENT_SCHEMA_VERSION: u32 = 4;

const REQUIRED_TABLES: [&str; 23] = [
    "schema_meta",
    "event_log",
    "history_segments",
    "forks",
    "threads",
    "thread_hook_ledger",
    "thread_core_state",
    "bot_plugins",
    "bots",
    "messages",
    "thread_history",
    "inbox_items",
    "turns",
    "tool_calls",
    "background_jobs",
    "job_wait_consumed",
    "model_requests",
    "model_responses",
    "checkpoints",
    "turn_resumes",
    "execution_interruptions",
    "wake_signals",
    "tool_idempotency",
];

const SCHEMA_SQL: &str = r#"
CREATE TABLE schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE event_log (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    thread_id TEXT,
    payload TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    segment_id TEXT,
    segment_parent_id TEXT
);

CREATE INDEX idx_event_log_segment ON event_log (segment_id);
CREATE INDEX idx_event_log_thread_order ON event_log (thread_id, seq);
CREATE INDEX idx_event_log_bot_seq ON event_log (bot_id, seq);

CREATE TRIGGER event_log_no_update
BEFORE UPDATE ON event_log
BEGIN
    SELECT RAISE(ABORT, 'event_log is append-only');
END;

CREATE TRIGGER event_log_no_delete
BEFORE DELETE ON event_log
BEGIN
    SELECT RAISE(ABORT, 'event_log is append-only');
END;

CREATE TABLE history_segments (
    segment_id TEXT PRIMARY KEY,
    owner_thread_id TEXT NOT NULL,
    parent_segment_id TEXT,
    first_seq INTEGER NOT NULL,
    last_seq INTEGER NOT NULL,
    created_seq INTEGER NOT NULL,
    CHECK (last_seq >= first_seq)
);

CREATE INDEX idx_history_segments_parent ON history_segments (parent_segment_id);
CREATE INDEX idx_history_segments_owner ON history_segments (owner_thread_id, created_seq);

CREATE TABLE forks (
    thread_id TEXT PRIMARY KEY,
    source_thread_id TEXT NOT NULL,
    prefix_head_segment_id TEXT,
    init_segment_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_seq INTEGER NOT NULL
);

CREATE INDEX idx_forks_source ON forks (source_thread_id);

CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    bot_id TEXT NOT NULL,
    title TEXT,
    parent_thread_id TEXT,
    priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 255),
    origin TEXT NOT NULL CHECK (origin IN ('user', 'automated')),
    status TEXT NOT NULL CHECK (status IN ('active', 'terminated', 'deleted')),
    head_segment_id TEXT,
    created_at INTEGER NOT NULL,
    created_seq INTEGER NOT NULL,
    tombstone_reason TEXT,
    created_by_plugin TEXT
);

CREATE INDEX idx_threads_bot ON threads (bot_id);
CREATE INDEX idx_threads_parent ON threads (parent_thread_id);

CREATE TABLE thread_hook_ledger (
    thread_id TEXT NOT NULL,
    scope_kind TEXT NOT NULL CHECK (scope_kind IN ('thread', 'root_turn', 'message')),
    scope_id TEXT NOT NULL,
    owner_kind TEXT NOT NULL CHECK (owner_kind IN ('core', 'plugin')),
    owner_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK (stage IN ('thread_init', 'fork_init', 'first_model_request', 'restart_recovery', 'turn_settled', 'thread_closed', 'inbox_delivered')),
    occurrence INTEGER NOT NULL CHECK (occurrence >= 0),
    outcome TEXT NOT NULL CHECK (outcome IN ('empty', 'appended', 'gate_proceed', 'gate_pending', 'observed', 'failed')),
    block_ids_json TEXT NOT NULL,
    PRIMARY KEY (thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence),
    CHECK ((scope_kind = 'thread' AND scope_id = '') OR (scope_kind IN ('root_turn', 'message') AND scope_id <> ''))
);

CREATE INDEX idx_thread_hook_ledger_thread ON thread_hook_ledger (thread_id, stage, owner_kind, owner_id);

CREATE TABLE thread_core_state (
    thread_id TEXT PRIMARY KEY,
    core_state_json TEXT NOT NULL
);

CREATE TABLE bots (
    id TEXT PRIMARY KEY,
    name TEXT,
    priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 255),
    status TEXT NOT NULL CHECK (status IN ('active', 'deleted')),
    created_at INTEGER NOT NULL,
    created_seq INTEGER NOT NULL
);

CREATE TABLE bot_plugins (
    bot_id TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    version_major INTEGER NOT NULL CHECK (version_major >= 0),
    version_minor INTEGER NOT NULL CHECK (version_minor >= 0),
    version_patch INTEGER NOT NULL CHECK (version_patch >= 0),
    config_json TEXT NOT NULL,
    order_seq INTEGER NOT NULL CHECK (order_seq >= 0),
    registered_seq INTEGER NOT NULL,
    PRIMARY KEY (bot_id, plugin_id)
);

CREATE INDEX idx_bot_plugins_order ON bot_plugins (bot_id, order_seq, plugin_id);

CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    message_json TEXT NOT NULL,
    item_type TEXT CHECK (item_type IN ('user', 'synthetic')),
    wake INTEGER NOT NULL,
    dedup_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    first_seq INTEGER NOT NULL,
    UNIQUE (thread_id, dedup_key)
);

CREATE INDEX idx_messages_thread ON messages (thread_id);

CREATE TABLE thread_history (
    thread_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY (thread_id, seq),
    UNIQUE (thread_id, message_id)
);

CREATE TABLE inbox_items (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    item_type TEXT NOT NULL CHECK (item_type IN ('user', 'synthetic')),
    delivery TEXT NOT NULL CHECK (delivery IN ('steer', 'queue')),
    wake INTEGER NOT NULL CHECK (wake IN (0, 1)),
    item_json TEXT NOT NULL,
    dedup_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    enqueue_seq INTEGER NOT NULL,
    UNIQUE (thread_id, dedup_key)
);

CREATE INDEX idx_inbox_pending ON inbox_items (thread_id, enqueue_seq);

CREATE TABLE model_requests (
    seq INTEGER PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    trigger_message_id TEXT NOT NULL,
    reply_message_id TEXT NOT NULL,
    message_ids_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_model_requests_thread ON model_requests (thread_id, seq);

CREATE TABLE model_responses (
    seq INTEGER PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    reply_message_id TEXT NOT NULL,
    content_json TEXT NOT NULL,
    finish_reason TEXT NOT NULL,
    usage_json TEXT,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_model_responses_thread ON model_responses (thread_id, seq);

CREATE TABLE checkpoints (
    seq INTEGER PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    reply_message_id TEXT NOT NULL,
    consumed_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    history_only INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx_checkpoints_thread ON checkpoints (thread_id, seq);

CREATE TABLE turns (
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    trigger_message_id TEXT,
    reply_message_id TEXT NOT NULL,
    message_ids_json TEXT,
    requested_seq INTEGER,
    requested_at INTEGER,
    responded_seq INTEGER,
    content_json TEXT,
    finish_reason TEXT,
    usage_json TEXT,
    failed_seq INTEGER,
    error_json TEXT,
    checkpointed_seq INTEGER,
    history_only INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (thread_id, turn_id)
);

CREATE INDEX idx_turns_thread_requested ON turns (thread_id, requested_seq);

CREATE TABLE turn_resumes (
    seq INTEGER PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    trigger_message_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (thread_id, trigger_message_id, attempt)
);

CREATE INDEX idx_turn_resumes_trigger ON turn_resumes (thread_id, trigger_message_id, attempt);

CREATE TABLE execution_interruptions (
    seq INTEGER PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_execution_interruptions_thread ON execution_interruptions (thread_id, seq);

CREATE TABLE wake_signals (
    seq INTEGER PRIMARY KEY,
    thread_id TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_wake_signals_thread ON wake_signals (thread_id, seq);

CREATE TABLE tool_idempotency (
    bot_id TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    canonical_arguments TEXT NOT NULL,
    outcome_json TEXT NOT NULL,
    PRIMARY KEY (bot_id, idem_key)
);

CREATE TABLE tool_calls (
    thread_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    turn_id TEXT,
    reply_message_id TEXT,
    provider_call_id TEXT,
    tool_name TEXT,
    input_json TEXT,
    idempotency_key TEXT,
    status TEXT NOT NULL CHECK (status IN ('started', 'completed', 'failed')),
    result_json TEXT,
    error_json TEXT,
    started_at INTEGER,
    finished_at INTEGER,
    history_only INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (thread_id, call_id)
);

CREATE INDEX idx_tool_calls_thread ON tool_calls (thread_id, status);
CREATE INDEX idx_tool_calls_turn ON tool_calls (thread_id, turn_id);
CREATE INDEX idx_tool_calls_call ON tool_calls (call_id);

CREATE UNIQUE INDEX idx_tool_calls_active_idem
ON tool_calls (bot_id, idempotency_key)
WHERE history_only = 0 AND idempotency_key IS NOT NULL;

CREATE TABLE background_jobs (
    job_id TEXT PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    reply_message_id TEXT NOT NULL,
    job_started_seq INTEGER NOT NULL,
    tool_name TEXT NOT NULL,
    job_type TEXT NOT NULL CHECK (job_type IN ('shell', 'subagent')),
    input_json TEXT NOT NULL,
    child_thread_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'error', 'cancelled')),
    background INTEGER NOT NULL CHECK (background IN (0, 1)),
    notification_id TEXT UNIQUE,
    notification_state TEXT NOT NULL CHECK (
        notification_state IN ('none', 'pending', 'admitted', 'delivered', 'cancelled', 'consumed_by_wait')
    ),
    result_json TEXT,
    output_text TEXT,
    error_json TEXT,
    timeout INTEGER,
    started_at INTEGER NOT NULL,
    completed_at INTEGER
);

CREATE INDEX idx_background_jobs_thread ON background_jobs (thread_id, job_started_seq);
CREATE INDEX idx_background_jobs_call ON background_jobs (call_id);
CREATE INDEX idx_background_jobs_status ON background_jobs (status, background);

CREATE TABLE job_wait_consumed (
    job_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    thread_id TEXT NOT NULL,
    wait_call_ids_json TEXT NOT NULL,
    notification_id TEXT
);

CREATE INDEX idx_job_wait_consumed_thread ON job_wait_consumed (thread_id, seq);
"#;

/// Initialize a new database or reject an existing incompatible one.
pub(crate) fn initialize_or_validate(conn: &mut Connection) -> Result<(), StorageError> {
    let tables = list_tables(conn)?;
    if tables.is_empty() {
        let tx = conn.transaction()?;
        tx.execute_batch(SCHEMA_SQL)?;
        tx.execute(
            "INSERT INTO schema_meta (key, value) VALUES ('schema_version', ?1)",
            [CURRENT_SCHEMA_VERSION.to_string()],
        )?;
        tx.commit()?;
        return Ok(());
    }
    if !tables.iter().any(|table| table == "schema_meta") {
        return Err(StorageError::UnsupportedSchema {
            found: None,
            expected: CURRENT_SCHEMA_VERSION,
        });
    }
    let found: Option<String> = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .ok();
    let found_version = found.as_deref().and_then(|value| value.parse::<u32>().ok());
    if found_version != Some(CURRENT_SCHEMA_VERSION) {
        return Err(StorageError::UnsupportedSchema {
            found,
            expected: CURRENT_SCHEMA_VERSION,
        });
    }
    for required in REQUIRED_TABLES {
        if !tables.iter().any(|table| table == required) {
            return Err(StorageError::UnsupportedSchema {
                found,
                expected: CURRENT_SCHEMA_VERSION,
            });
        }
    }
    Ok(())
}

fn list_tables(conn: &Connection) -> Result<Vec<String>, StorageError> {
    let mut stmt = conn.prepare(
        "SELECT name FROM sqlite_master
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
         ORDER BY name",
    )?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let mut tables = Vec::new();
    for row in rows {
        tables.push(row?);
    }
    Ok(tables)
}

/// Read the stored schema version, if present.
pub fn schema_version(conn: &Connection) -> Result<u32, StorageError> {
    let raw: String = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .map_err(|_| StorageError::UnsupportedSchema {
            found: None,
            expected: CURRENT_SCHEMA_VERSION,
        })?;
    raw.parse::<u32>()
        .map_err(|_| StorageError::UnsupportedSchema {
            found: Some(raw),
            expected: CURRENT_SCHEMA_VERSION,
        })
}
