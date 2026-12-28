-- Add trigger and reply message identifiers to the derived model request view.
-- Spec: docs/architecture/persistence.md

DROP TABLE model_requests;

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
