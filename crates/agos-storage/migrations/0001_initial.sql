-- Initial Agos storage schema: global append-only event log and derived views.
-- Spec: docs/architecture/persistence.md

CREATE TABLE event_log (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    thread_id TEXT,
    payload TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_event_log_bot_seq ON event_log (bot_id, seq);
CREATE INDEX idx_event_log_thread_seq ON event_log (thread_id, seq);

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

CREATE TABLE bots (
    id TEXT PRIMARY KEY,
    name TEXT,
    created_at INTEGER NOT NULL,
    created_seq INTEGER NOT NULL UNIQUE
);

CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    bot_id TEXT NOT NULL,
    title TEXT,
    created_at INTEGER NOT NULL,
    created_seq INTEGER NOT NULL UNIQUE
);

CREATE INDEX idx_threads_bot ON threads (bot_id);

CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    message_json TEXT NOT NULL,
    wake INTEGER NOT NULL,
    dedup_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    first_seq INTEGER NOT NULL
);

CREATE INDEX idx_messages_thread ON messages (thread_id);

CREATE TABLE thread_history (
    thread_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY (thread_id, seq),
    UNIQUE (message_id)
);

CREATE TABLE inbox (
    thread_id TEXT NOT NULL,
    enqueue_seq INTEGER NOT NULL,
    message_id TEXT NOT NULL UNIQUE,
    dedup_key TEXT NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0,
    consumed_seq INTEGER,
    PRIMARY KEY (thread_id, enqueue_seq),
    UNIQUE (thread_id, dedup_key)
);

CREATE INDEX idx_inbox_pending ON inbox (thread_id, consumed, enqueue_seq);

CREATE TABLE model_requests (
    seq INTEGER PRIMARY KEY,
    bot_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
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
