-- Harden append-only event log triggers against INSERT OR REPLACE.
-- Spec: docs/architecture/persistence.md

DROP TRIGGER IF EXISTS event_log_no_insert;

CREATE TRIGGER event_log_no_insert
BEFORE INSERT ON event_log
WHEN EXISTS (SELECT 1 FROM event_log WHERE seq = NEW.seq)
BEGIN
    SELECT RAISE(ABORT, 'event_log is append-only');
END;
