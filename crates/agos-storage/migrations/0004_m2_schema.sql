-- Final M2 Agos storage schema (no forward compatibility with M1 v3).
-- Spec: docs/architecture/persistence.md

CREATE TABLE event_log (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    thread_id TEXT,
    payload TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    copied_from_source_thread_id TEXT,
    copied_from_source_seq INTEGER,
    CHECK (
        (copied_from_source_thread_id IS NULL AND copied_from_source_seq IS NULL)
        OR (copied_from_source_thread_id IS NOT NULL AND copied_from_source_seq IS NOT NULL)
    )
);

CREATE INDEX idx_event_log_bot_seq ON event_log (bot_id, seq);
CREATE INDEX idx_event_log_thread_seq ON event_log (thread_id, seq);
CREATE UNIQUE INDEX idx_event_log_copied_unique
    ON event_log (thread_id, copied_from_source_thread_id, copied_from_source_seq)
    WHERE copied_from_source_thread_id IS NOT NULL;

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

CREATE TRIGGER event_log_no_insert
BEFORE INSERT ON event_log
WHEN EXISTS (SELECT 1 FROM event_log WHERE seq = NEW.seq)
BEGIN
    SELECT RAISE(ABORT, 'event_log is append-only');
END;

CREATE TABLE bots (
    id TEXT PRIMARY KEY,
    name TEXT,
    priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 255),
    status TEXT NOT NULL CHECK (status IN ('active', 'deleted')),
    created_at INTEGER NOT NULL,
    created_seq INTEGER NOT NULL UNIQUE
);

CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    bot_id TEXT NOT NULL,
    title TEXT,
    parent_thread_id TEXT,
    priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 255),
    status TEXT NOT NULL CHECK (status IN ('active', 'terminated', 'deleted')),
    created_at INTEGER NOT NULL,
    created_seq INTEGER NOT NULL UNIQUE
);

CREATE INDEX idx_threads_bot ON threads (bot_id);
CREATE INDEX idx_threads_parent ON threads (parent_thread_id);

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
    enqueue_seq INTEGER NOT NULL UNIQUE,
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
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_checkpoints_thread ON checkpoints (thread_id, seq);

CREATE TABLE turns (
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    trigger_message_id TEXT NOT NULL,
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

CREATE TABLE tool_calls (
    call_id TEXT PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    reply_message_id TEXT NOT NULL,
    provider_call_id TEXT,
    tool_name TEXT NOT NULL,
    input_json TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('started', 'completed', 'failed')),
    result_json TEXT,
    error_json TEXT,
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    UNIQUE (bot_id, idempotency_key)
);

CREATE INDEX idx_tool_calls_thread ON tool_calls (thread_id, status);
CREATE INDEX idx_tool_calls_turn ON tool_calls (thread_id, turn_id);
CREATE INDEX idx_tool_calls_status ON tool_calls (status);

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
    description TEXT,
    input_json TEXT NOT NULL,
    child_thread_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'error', 'cancelled')),
    background INTEGER NOT NULL CHECK (background IN (0, 1)),
    notification_id TEXT UNIQUE,
    notification_state TEXT NOT NULL CHECK (
        notification_state IN ('none', 'pending', 'admitted', 'delivered', 'cancelled', 'consumed_by_wait')
    ),
    output_json TEXT,
    result_json TEXT,
    error_json TEXT,
    timeout INTEGER,
    started_at INTEGER NOT NULL,
    completed_at INTEGER
);

CREATE INDEX idx_background_jobs_thread ON background_jobs (thread_id, job_started_seq);
CREATE INDEX idx_background_jobs_call ON background_jobs (call_id);
CREATE INDEX idx_background_jobs_status ON background_jobs (status, background);

CREATE TABLE job_completion_meta (
    job_id TEXT PRIMARY KEY,
    completed_seq INTEGER NOT NULL
);

CREATE TABLE job_wait_consumed (
    job_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    wait_call_ids_json TEXT NOT NULL,
    notification_id TEXT
);

CREATE TABLE fork_state (
    thread_id TEXT PRIMARY KEY,
    source_thread_id TEXT NOT NULL,
    source_seq INTEGER,
    finalized INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE fork_records (
    thread_id TEXT PRIMARY KEY,
    source_thread_id TEXT NOT NULL,
    source_seq INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    created_seq INTEGER NOT NULL
);
