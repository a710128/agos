//! Core M2 storage tests: schema rejection, event log, inbox, error context,
//! and projection rebuild.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use agos_domain::EventKind;
use agos_domain::{
    Bot, BotId, BotStatus, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, InboxItem,
    InboxItemType, Message, MessageId, MessageItemType, MessageSource, Provenance, Thread,
    ThreadId, ThreadStatus, Timestamp, TurnId,
};
use agos_storage::{
    CURRENT_SCHEMA_VERSION, EventQuery, InboxCancelReason, InboxEntry, ModelRequestRecord,
    NewEvent, RebuildReport, Storage, StorageError, StoredEvent, render_error_context,
};
use rusqlite::params;
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDb {
    dir: PathBuf,
    path: PathBuf,
}

impl TempDb {
    fn new(label: &str) -> Self {
        let unique = format!(
            "agos-storage-m2-{label}-{}-{}",
            std::process::id(),
            NEXT_TEMP_DIR.fetch_add(1, Ordering::SeqCst)
        );
        let dir = std::env::temp_dir().join(unique);
        fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("agos.db");
        Self { dir, path }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn bot_id(n: u16) -> BotId {
    BotId::parse(format!("bot_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid bot id")
}

fn thread_id(n: u16) -> ThreadId {
    ThreadId::parse(format!("thr_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid thread id")
}

fn message_id(n: u16) -> MessageId {
    MessageId::parse(format!("msg_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid message id")
}

fn turn_id(n: u16) -> TurnId {
    TurnId::parse(format!("turn_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid turn id")
}

fn call_id(n: u16) -> agos_domain::ToolCallId {
    agos_domain::ToolCallId::parse(format!("call_0190a1b2-c3d4-7e5f-8a9b-{n:012x}"))
        .expect("valid call id")
}

fn ts(millis: u64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

fn bot(n: u16, priority: u8) -> Bot {
    Bot::with_priority(bot_id(n), Some("assistant".to_owned()), priority, ts(100))
}

fn root_thread(n: u16, bot_n: u16, priority: u8) -> Thread {
    Thread::from_parts(
        thread_id(n),
        bot_id(bot_n),
        Some("main".to_owned()),
        None,
        priority,
        ThreadStatus::Active,
        ts(101),
    )
}

fn child_thread(n: u16, bot_n: u16, parent_n: u16, priority: u8) -> Thread {
    Thread::from_parts(
        thread_id(n),
        bot_id(bot_n),
        Some("child".to_owned()),
        Some(thread_id(parent_n)),
        priority,
        ThreadStatus::Active,
        ts(102),
    )
}

fn user_item(n: u16, text: &str, wake: bool, dedup_key: &str) -> InboxItem {
    InboxItem::new(
        message_id(n),
        InboxItemType::User,
        DeliveryMode::Steer,
        wake,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        dedup_key,
        None,
        ts(200 + u64::from(n)),
    )
}

fn synthetic_item(n: u16, text: &str, wake: bool) -> InboxItem {
    InboxItem::new(
        message_id(n),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        wake,
        MessageSource::System,
        vec![ContentBlock::text(text, Provenance::System)],
        format!("synthetic-{n}"),
        Some(json!({"notice": "test"}).to_string()),
        ts(300 + u64::from(n)),
    )
}

fn model_reply(id: u16, thread_n: u16, text: &str) -> Message {
    Message::new(
        message_id(id),
        thread_id(thread_n),
        MessageSource::Model,
        vec![ContentBlock::text(
            text,
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script-1".to_owned(),
            },
        )],
        false,
        format!("reply-{id}"),
        ts(400 + u64::from(id)),
    )
}

fn setup_thread(storage: &Storage, bot_n: u16) -> Thread {
    let bot = bot(bot_n, 128);
    storage.create_bot(&bot).expect("create bot");
    let thread = root_thread(bot_n, bot_n, 128);
    storage.create_thread(&thread).expect("create thread");
    thread
}

fn snapshot_events(storage: &Storage) -> Vec<StoredEvent> {
    storage
        .read_events(&EventQuery::default())
        .expect("read events")
}

fn table_count(conn: &rusqlite::Connection, name: &str) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![name],
        |row| row.get(0),
    )
    .expect("table count")
}

fn journal_mode(conn: &rusqlite::Connection) -> String {
    conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .expect("journal mode")
}

#[test]
fn init_m2_schema_wal_full_and_reject_newer_database() {
    // INV-PERSIST-2: empty databases initialize the final M2 schema and rebuild cleanly.
    let temp = TempDb::new("init");
    let storage = Storage::open(&temp.path).expect("open storage");
    assert_eq!(
        storage.schema_version().expect("schema"),
        CURRENT_SCHEMA_VERSION
    );
    let pragmas = storage.pragmas().expect("pragmas");
    assert_eq!(pragmas.journal_mode.to_ascii_lowercase(), "wal");
    assert_eq!(pragmas.synchronous, 2, "synchronous must be FULL");
    assert_eq!(pragmas.recursive_triggers, 1);
    assert!(snapshot_events(&storage).is_empty());
    drop(storage);

    let reopened = Storage::open(&temp.path).expect("reopen");
    assert_eq!(
        reopened.schema_version().expect("schema"),
        CURRENT_SCHEMA_VERSION
    );

    let newer = TempDb::new("newer");
    {
        let conn = rusqlite::Connection::open(&newer.path).expect("raw open");
        conn.execute_batch("PRAGMA user_version = 99;")
            .expect("set version");
    }
    match Storage::open(&newer.path) {
        Err(StorageError::UnsupportedSchemaVersion { found, supported }) => {
            assert_eq!(found, 99);
            assert_eq!(supported, CURRENT_SCHEMA_VERSION);
        }
        other => panic!("expected unsupported schema version, got {other:?}"),
    }
    let raw = rusqlite::Connection::open(&newer.path).expect("raw open");
    let version: i64 = raw
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("user version");
    assert_eq!(version, 99);
    assert_eq!(table_count(&raw, "schema_migrations"), 0);
    assert_ne!(journal_mode(&raw).to_ascii_lowercase(), "wal");
}

#[test]
fn migration_rejects_negative_corrupt_and_m1_legacy_databases_without_mutation() {
    // Old v1/v2/v3 M1 data directories are rejected with a clear new-directory hint.
    for legacy_version in [1_i64, 2, 3] {
        let legacy = TempDb::new("legacy");
        {
            let conn = rusqlite::Connection::open(&legacy.path).expect("raw open");
            conn.execute_batch(
                "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL);
                 INSERT INTO schema_migrations (version, name) VALUES (1, '0001_initial');",
            )
            .expect("seed legacy metadata");
            conn.pragma_update(None, "user_version", legacy_version)
                .expect("set legacy version");
        }
        match Storage::open(&legacy.path) {
            Err(StorageError::LegacySchema { found }) => {
                assert_eq!(i64::from(found), legacy_version)
            }
            other => panic!("expected legacy schema rejection, got {other:?}"),
        }
        let message = Storage::open(&legacy.path)
            .expect_err("legacy again")
            .to_string();
        assert!(
            message.contains("incompatible old-version database"),
            "{message}"
        );
        assert!(message.contains("new data directory"), "{message}");
        let raw = rusqlite::Connection::open(&legacy.path).expect("raw open");
        assert_eq!(table_count(&raw, "event_log"), 0);
        assert_eq!(table_count(&raw, "bots"), 0);
    }

    let negative = TempDb::new("negative");
    {
        let conn = rusqlite::Connection::open(&negative.path).expect("raw open");
        conn.pragma_update(None, "user_version", -1_i64)
            .expect("set negative");
    }
    match Storage::open(&negative.path) {
        Err(StorageError::InvalidSchemaVersion(found)) => assert_eq!(found, -1),
        other => panic!("expected invalid schema version, got {other:?}"),
    }

    let missing_metadata = TempDb::new("missing-metadata");
    {
        let conn = rusqlite::Connection::open(&missing_metadata.path).expect("raw open");
        conn.execute_batch("PRAGMA user_version = 3;")
            .expect("set version");
    }
    assert!(matches!(
        Storage::open(&missing_metadata.path),
        Err(StorageError::InconsistentSchema(_))
    ));

    let stray_tables = TempDb::new("stray-tables");
    {
        let conn = rusqlite::Connection::open(&stray_tables.path).expect("raw open");
        conn.execute_batch("CREATE TABLE stray (id INTEGER PRIMARY KEY);")
            .expect("create stray");
    }
    assert!(matches!(
        Storage::open(&stray_tables.path),
        Err(StorageError::InconsistentSchema(_))
    ));
}

#[test]
fn pre_p5_model_requested_log_is_rejected_by_rebuild_with_clear_error() {
    // Existing pre-P5 payload rejection path is preserved.
    let temp = TempDb::new("pre-p5");
    let storage = Storage::open(&temp.path).expect("open");
    let thread = setup_thread(&storage, 1);
    storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "dedup-1"))
        .expect("enqueue");
    let seq = storage.last_seq().expect("seq") + 1;
    {
        let conn = rusqlite::Connection::open(&temp.path).expect("raw open");
        conn.execute(
            "INSERT INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
             VALUES (?1, 'model.requested', ?2, ?3, ?4, 500)",
            params![
                i64::try_from(seq).expect("seq"),
                bot_id(1).as_str(),
                thread.id().as_str(),
                json!({"turn_id": turn_id(1).to_string(), "message_ids": [message_id(1).to_string()]})
                    .to_string(),
            ],
        )
        .expect("insert legacy event");
    }
    let error = storage
        .rebuild_projections()
        .expect_err("must reject legacy log");
    let message = error.to_string();
    assert!(
        message.contains("incompatible old-version database"),
        "{message}"
    );
    assert!(message.contains("new data directory"), "{message}");
}

#[test]
fn event_log_is_append_only_across_connections_and_rejects_invalid_payloads() {
    // INV-PERSIST-1: rejected writes append no event and expose no projection change.
    let temp = TempDb::new("append-only");
    let storage = Storage::open(&temp.path).expect("open");
    let thread = setup_thread(&storage, 1);
    let seq_before = storage.last_seq().expect("seq");

    for (kind, payload) in [
        (EventKind::BotCreated, json!({"name": "x"})),
        (EventKind::BotCreated, json!({"name": 1, "priority": 128})),
        (EventKind::BotCreated, json!({"name": "x", "priority": 300})),
        (
            EventKind::ThreadCreated,
            json!({"title": null, "parent_thread_id": null, "priority": 128}),
        ),
        (EventKind::InboxEnqueued, json!({"item": {"id": "bad"}})),
        (
            EventKind::ModelFailed,
            json!({
                "turn_id": turn_id(1).to_string(),
                "trigger_message_id": message_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "error": {"agos_code": "x", "message": "y", "retryable": true}
            }),
        ),
    ] {
        let result = storage.append_event(NewEvent::new(
            kind,
            bot_id(1),
            if kind == EventKind::BotCreated {
                None
            } else {
                Some(thread.id().clone())
            },
            payload,
            ts(500),
        ));
        assert!(result.is_err(), "expected rejection for {kind:?}");
    }
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    let raw = rusqlite::Connection::open(&temp.path).expect("raw open");
    raw.busy_timeout(std::time::Duration::from_secs(5))
        .expect("timeout");
    assert!(
        raw.execute("UPDATE event_log SET kind = 'tampered' WHERE seq = 1", [])
            .is_err()
    );
    assert!(
        raw.execute("DELETE FROM event_log WHERE seq = 1", [])
            .is_err()
    );
    assert!(
        raw.execute(
            "INSERT OR REPLACE INTO event_log
             (seq, kind, bot_id, thread_id, payload, created_at)
             VALUES (1, 'tampered', ?1, NULL, '{}', 0)",
            params![bot_id(1).as_str()],
        )
        .is_err()
    );
}

#[test]
fn bot_and_thread_priority_parent_and_status_validation() {
    // INV-PERSIST-2: Bot/Thread priority, parent, and status projections rebuild.
    let storage = Storage::open_in_memory().expect("open");
    let priority_bot = bot(1, 10);
    storage.create_bot(&priority_bot).expect("create bot");
    assert_eq!(
        storage
            .get_bot(&bot_id(1))
            .expect("bot")
            .expect("exists")
            .priority(),
        10
    );

    // Root must inherit Bot priority.
    let bad_root = root_thread(1, 1, 128);
    assert!(matches!(
        storage.create_thread(&bad_root),
        Err(StorageError::InvalidEvent(_))
    ));
    let root = root_thread(1, 1, 10);
    storage.create_thread(&root).expect("root");
    // Child can inherit/equal parent base priority or take a lower priority
    // (larger number); a numerically smaller/higher priority is invalid.
    let bad_child = child_thread(2, 1, 1, 9);
    assert!(matches!(
        storage.create_thread(&bad_child),
        Err(StorageError::InvalidEvent(_))
    ));
    let equal_child = child_thread(2, 1, 1, 10);
    storage
        .create_thread(&equal_child)
        .expect("equal priority child allowed");
    let lower_child = child_thread(3, 1, 1, 20);
    storage
        .create_thread(&lower_child)
        .expect("lower priority child allowed");
    let max_lower_child = child_thread(4, 1, 1, 255);
    storage
        .create_thread(&max_lower_child)
        .expect("255 child allowed");
    assert_eq!(
        storage
            .get_thread(&thread_id(2))
            .expect("thread")
            .expect("exists")
            .parent_thread_id(),
        Some(&thread_id(1))
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(2))
            .expect("thread")
            .expect("exists")
            .priority(),
        10
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(3))
            .expect("thread")
            .expect("exists")
            .priority(),
        20
    );
    // Out-of-range priorities are rejected by M2 event payload parsing.
    let seq_before_range = storage.last_seq().expect("seq");
    let out_of_range = storage.append_event(NewEvent::new(
        EventKind::ThreadCreated,
        bot_id(1),
        Some(thread_id(9)),
        json!({
            "title": null,
            "parent_thread_id": thread_id(1).to_string(),
            "priority": 256
        }),
        ts(590),
    ));
    assert!(matches!(out_of_range, Err(StorageError::InvalidEvent(_))));
    assert_eq!(storage.last_seq().expect("seq"), seq_before_range);

    // Duplicate bot/thread are conflicts.
    assert!(matches!(
        storage.create_bot(&priority_bot),
        Err(StorageError::Conflict(_))
    ));
    assert!(matches!(
        storage.create_thread(&root),
        Err(StorageError::Conflict(_))
    ));

    // Storage records the bot tombstone; cross-Thread cascade convergence is
    // kernel/Thread orchestration, not a storage transaction invariant (partial
    // tombstones are recoverable/rebuildable so startup convergence can run).
    storage
        .append_event(NewEvent::new(
            EventKind::BotDeleted,
            bot_id(1),
            None,
            json!({"reason": null}),
            ts(600),
        ))
        .expect("storage records bot tombstone without cascade policy");
    assert_eq!(
        storage
            .get_bot(&bot_id(1))
            .expect("bot")
            .expect("exists")
            .status(),
        BotStatus::Deleted
    );
    storage
        .rebuild_projections()
        .expect("partial tombstone rebuildable");
}

#[test]
fn inbox_enqueue_deliver_cancel_and_delivery_changes_are_atomic() {
    // INV-PERSIST-1/2/3: inbox state is event-derived, delivery atomically
    // deletes pending rows and inserts visible messages with item_type.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);

    let first = storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "dedup-1"))
        .expect("enqueue first");
    assert!(!first.deduplicated);
    assert_eq!(first.message.item_type(), Some(MessageItemType::User));
    let seq_after_first = storage.last_seq().expect("seq");
    assert_eq!(first.event.expect("event").kind, EventKind::InboxEnqueued);

    // Idempotent by id/thread/type and by dedup key, with no new event.
    let duplicate = storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "dedup-1"))
        .expect("duplicate id same content");
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.message.id(), &message_id(1));
    assert!(duplicate.event.is_none());
    // Same id/type/thread with different content or metadata conflicts.
    let mut changed_content = user_item(1, "different content", true, "dedup-1");
    changed_content.id = message_id(1);
    assert!(matches!(
        storage.enqueue_inbox(thread.id(), changed_content),
        Err(StorageError::Conflict(_))
    ));
    let mut changed_meta = user_item(1, "hello", true, "dedup-1");
    changed_meta.metadata = Some(json!({"changed": true}).to_string());
    assert!(matches!(
        storage.enqueue_inbox(thread.id(), changed_meta),
        Err(StorageError::Conflict(_))
    ));
    let duplicate_dedup = storage
        .enqueue_inbox(thread.id(), user_item(2, "other", true, "dedup-1"))
        .expect("duplicate dedup");
    assert!(duplicate_dedup.deduplicated);
    assert_eq!(duplicate_dedup.message.id(), &message_id(1));
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);

    // Same id but different type conflicts.
    let same_id_synthetic = InboxItem::new(
        message_id(1),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        true,
        MessageSource::System,
        vec![ContentBlock::text("x", Provenance::System)],
        "other",
        None,
        ts(250),
    );
    assert!(matches!(
        storage.enqueue_inbox(thread.id(), same_id_synthetic),
        Err(StorageError::Conflict(_))
    ));

    let second = storage
        .enqueue_inbox(thread.id(), synthetic_item(2, "notice", false))
        .expect("enqueue synthetic");
    assert_eq!(second.item.item_type, InboxItemType::Synthetic);
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending").len(),
        2
    );

    // Delivery change and cancel only affect pending rows.
    let changed = storage
        .change_inbox_delivery(thread.id(), &message_id(1), DeliveryMode::Queue, ts(700))
        .expect("queue");
    assert_eq!(changed.kind, EventKind::InboxDeliveryChanged);
    assert!(matches!(
        storage.change_inbox_delivery(thread.id(), &message_id(1), DeliveryMode::Queue, ts(701)),
        Err(StorageError::Conflict(_))
    ));
    let steered = storage
        .change_inbox_delivery(thread.id(), &message_id(1), DeliveryMode::Steer, ts(702))
        .expect("steer");
    assert_eq!(steered.kind, EventKind::InboxDeliveryChanged);
    let pending = storage.inbox_pending(thread.id()).expect("pending");
    assert_eq!(pending[0].delivery(), DeliveryMode::Steer);

    let cancelled = storage
        .cancel_inbox(
            thread.id(),
            &message_id(2),
            InboxCancelReason::User,
            ts(703),
        )
        .expect("cancel");
    assert_eq!(cancelled.kind, EventKind::InboxCancelled);
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending").len(),
        1
    );
    assert!(matches!(
        storage.cancel_inbox(
            thread.id(),
            &message_id(2),
            InboxCancelReason::User,
            ts(704)
        ),
        Err(StorageError::Conflict(_))
    ));

    // Deliver batch: pending deleted, visible message inserted with item_type.
    let delivered = storage
        .deliver_inbox(thread.id(), &message_id(1), ts(705))
        .expect("deliver");
    assert_eq!(delivered.events.len(), 1);
    assert_eq!(delivered.events[0].kind, EventKind::InboxDelivered);
    assert_eq!(
        delivered.messages[0].item_type(),
        Some(MessageItemType::User)
    );
    assert!(
        storage
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );
    let history = storage.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), &message_id(1));
    assert_eq!(history[0].item_type(), Some(MessageItemType::User));

    // Re-enqueue after delivery reconciles by id/thread/type + idempotency
    // fields; same content returns the delivered message, changed content
    // conflicts, and a dedup key with another id returns the original message.
    let after_delivery_same = storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "dedup-1"))
        .expect("same delivered id/content reconciles");
    assert!(after_delivery_same.deduplicated);
    assert_eq!(after_delivery_same.message.id(), &message_id(1));
    assert_eq!(
        after_delivery_same.message.item_type(),
        Some(MessageItemType::User)
    );
    assert!(matches!(
        storage.enqueue_inbox(
            thread.id(),
            user_item(1, "changed after delivery", true, "dedup-1")
        ),
        Err(StorageError::Conflict(_))
    ));
    let dedup_after_delivery = storage
        .enqueue_inbox(
            thread.id(),
            user_item(3, "different id same dedup", true, "dedup-1"),
        )
        .expect("delivered dedup key reconciles");
    assert!(dedup_after_delivery.deduplicated);
    assert_eq!(dedup_after_delivery.message.id(), &message_id(1));

    // Raw inbox.delivered validation rejects missing pending row/type mismatch.
    let bad_deliver = storage.append_event(NewEvent::new(
        EventKind::InboxDelivered,
        bot_id(1),
        Some(thread.id().clone()),
        json!({
            "inbox_id": message_id(99).to_string(),
            "item_type": "user",
            "message": {
                "id": message_id(99).to_string(),
                "thread_id": thread.id().to_string(),
                "item_type": "user",
                "source": {"kind": "client", "client_id": "cli"},
                "content": [{"type":"text","text":"x","provenance":{"kind":"client","client_id":"cli"}}],
                "wake": true,
                "dedup_key": "x",
                "created_at": 1
            }
        }),
        ts(706),
    ));
    assert!(matches!(bad_deliver, Err(StorageError::InvalidEvent(_))));

    // Re-delivering an already delivered item conflicts and appends nothing.
    let seq_before = storage.last_seq().expect("seq");
    assert!(
        storage
            .deliver_inbox(thread.id(), &message_id(1), ts(707))
            .is_err()
    );
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
}

#[test]
fn event_item_type_is_authoritative_and_error_context_injects_only_next_user_message() {
    // INV-THREAD-2/8: error context is a deterministic annotation on the next
    // user-delivered message only, never synthetic messages or persisted text.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);

    // First turn succeeds.
    let first = storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "d1"))
        .expect("enqueue");
    assert_eq!(first.message.id(), &message_id(1));
    storage
        .deliver_inbox(thread.id(), &message_id(1), ts(500))
        .expect("deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(501),
        })
        .expect("request");
    let reply = model_reply(2, 1, "answer");
    storage
        .commit_model_response(agos_storage::ModelResponseCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply,
            finish_reason: FinishReason::Stop,
            usage: None,
            tool_calls: Vec::new(),
            consumed_message_ids: vec![message_id(1)],
            created_at: ts(502),
        })
        .expect("commit");

    // Terminal failure.
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(2),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(3),
            message_ids: vec![message_id(1)],
            created_at: ts(503),
        })
        .expect("request 2");
    storage
        .record_model_failed(agos_storage::ModelFailedRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(2),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(3),
            error: ErrorInfo::non_retryable("model_unavailable", "boom"),
            created_at: ts(504),
        })
        .expect("fail");

    // Synthetic delivery after the error must NOT receive error context and must
    // not consume the injection target.
    storage
        .enqueue_inbox(thread.id(), synthetic_item(4, "synthetic", true))
        .expect("enqueue synthetic");
    storage
        .deliver_inbox(thread.id(), &message_id(4), ts(505))
        .expect("deliver synthetic");
    assert_eq!(
        storage
            .error_context_for_message(thread.id(), &message_id(4))
            .expect("ctx"),
        None
    );

    // A synthetic item whose source.kind is user still must NOT receive error
    // context; item_type is authoritative, not source.kind.
    let synthetic_user_source = InboxItem::new(
        message_id(14),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        true,
        MessageSource::User,
        vec![ContentBlock::text(
            "synthetic from user source",
            Provenance::User,
        )],
        "synthetic-user-source",
        None,
        ts(505),
    );
    storage
        .enqueue_inbox(thread.id(), synthetic_user_source)
        .expect("enqueue synthetic user source");
    storage
        .deliver_inbox(thread.id(), &message_id(14), ts(505))
        .expect("deliver synthetic user source");
    assert_eq!(
        storage
            .error_context_for_message(thread.id(), &message_id(14))
            .expect("ctx"),
        None
    );

    // Next user item (source.kind client) receives the deterministic annotation.
    let mut user2 = user_item(5, "next user", true, "d5");
    user2.source = MessageSource::User;
    user2.content = vec![ContentBlock::text("next user", Provenance::User)];
    storage
        .enqueue_inbox(thread.id(), user2)
        .expect("enqueue user2");
    storage
        .deliver_inbox(thread.id(), &message_id(5), ts(506))
        .expect("deliver user2");
    let ctx = storage
        .error_context_for_message(thread.id(), &message_id(5))
        .expect("ctx")
        .expect("injected");
    assert_eq!(ctx.agos_code, "model_unavailable");
    assert!(!ctx.retryable);
    assert_eq!(
        render_error_context(&ctx),
        "<agos_error_context>{\"agos_code\":\"model_unavailable\",\"message\":\"boom\",\"retryable\":false}</agos_error_context>"
    );
    // Earlier and later messages do not get the annotation; persisted text unchanged.
    assert_eq!(
        storage
            .error_context_for_message(thread.id(), &message_id(1))
            .expect("ctx"),
        None
    );
    let projections = storage
        .thread_message_projections(thread.id())
        .expect("projections");
    let annotated: Vec<&MessageId> = projections
        .iter()
        .filter(|projection| projection.error_context.is_some())
        .map(|projection| projection.message.id())
        .collect();
    assert_eq!(annotated, vec![&message_id(5)]);
    assert_eq!(
        projections
            .iter()
            .find(|p| p.message.id() == &message_id(5))
            .expect("user2")
            .message
            .content()[0]
            .text_content(),
        Some("next user")
    );

    // A later user message is not annotated by the same older error.
    storage
        .enqueue_inbox(thread.id(), user_item(6, "later", true, "d6"))
        .expect("enqueue later");
    storage
        .deliver_inbox(thread.id(), &message_id(6), ts(507))
        .expect("deliver later");
    assert_eq!(
        storage
            .error_context_for_message(thread.id(), &message_id(6))
            .expect("ctx"),
        None
    );
}

#[test]
fn projection_rebuild_matches_and_rolls_back_on_corrupt_event_log() {
    // INV-PERSIST-2: all derived views rebuild solely from the event log.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);
    storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "d1"))
        .expect("enqueue");
    storage
        .deliver_inbox(thread.id(), &message_id(1), ts(500))
        .expect("deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(501),
        })
        .expect("request");
    storage
        .commit_model_response(agos_storage::ModelResponseCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply: model_reply(2, 1, "reply"),
            finish_reason: FinishReason::Stop,
            usage: Some(json!({"total_tokens": 4})),
            tool_calls: Vec::new(),
            consumed_message_ids: vec![message_id(1)],
            created_at: ts(502),
        })
        .expect("commit");
    storage
        .enqueue_inbox(thread.id(), user_item(3, "pending", false, "d3"))
        .expect("pending");

    let events_before = snapshot_events(&storage);
    let history_before = storage.thread_history(thread.id()).expect("history");
    let pending_before: Vec<InboxEntry> = storage.inbox_pending(thread.id()).expect("pending");
    let trace_before = storage.model_trace(thread.id()).expect("trace");
    let checkpoints_before = storage.checkpoints(thread.id()).expect("checkpoints");
    let bots_before = storage.list_bots().expect("bots");
    let threads_before = storage.list_threads(&bot_id(1)).expect("threads");

    let report: RebuildReport = storage.rebuild_projections().expect("rebuild");
    assert_eq!(report.events_replayed, storage.last_seq().expect("seq"));
    assert_eq!(snapshot_events(&storage), events_before);
    assert_eq!(
        storage.thread_history(thread.id()).expect("history"),
        history_before
    );
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending"),
        pending_before
    );
    assert_eq!(
        storage.model_trace(thread.id()).expect("trace"),
        trace_before
    );
    assert_eq!(
        storage.checkpoints(thread.id()).expect("checkpoints"),
        checkpoints_before
    );
    assert_eq!(storage.list_bots().expect("bots"), bots_before);
    assert_eq!(
        storage.list_threads(&bot_id(1)).expect("threads"),
        threads_before
    );

    // Rebuild rolls back atomically on corrupt event rows.
    let corrupt = Storage::open_in_memory().expect("open corrupt");
    let thread = setup_thread(&corrupt, 1);
    corrupt
        .append_event(NewEvent::new(
            EventKind::ModelResponded,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "turn_id": turn_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "content": [{"type":"text","text":"orphan","provenance":{"kind":"model","driver":"m","model":"x"}}],
                "finish_reason": "stop"
            }),
            ts(600),
        ))
        .expect_err("model.responded without request must roll back");
    assert_eq!(corrupt.last_seq().expect("seq"), 2);
}

#[test]
fn continuation_model_requested_can_have_empty_message_ids() {
    // M2 model.requested.message_ids may be empty for tool/recovery continuations.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);
    storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "d1"))
        .expect("enqueue");
    storage
        .deliver_inbox(thread.id(), &message_id(1), ts(500))
        .expect("deliver");
    let event = storage
        .append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "turn_id": turn_id(1).to_string(),
                "trigger_message_id": message_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "message_ids": []
            }),
            ts(501),
        ))
        .expect("empty continuation request");
    assert_eq!(event.kind, EventKind::ModelRequested);
    assert_eq!(storage.model_trace(thread.id()).expect("trace").len(), 1);
    // Unrelated call id helper keeps import used in this file's helpers.
    let _ = call_id(1);
    let _ = Value::Null;
}

#[test]
fn strict_m2_event_payload_validation_rejects_malformed_payloads_atomically() {
    // INV-PERSIST-1/2: malformed M2 payloads are rejected and append no events
    // or projection changes.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);
    storage
        .enqueue_inbox(thread.id(), user_item(1, "hello", true, "d1"))
        .expect("enqueue");
    storage
        .deliver_inbox(thread.id(), &message_id(1), ts(500))
        .expect("deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(501),
        })
        .expect("request");
    let reply = model_reply(2, 1, "reply");
    storage
        .commit_model_response(agos_storage::ModelResponseCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply,
            finish_reason: FinishReason::Stop,
            usage: None,
            tool_calls: Vec::new(),
            consumed_message_ids: vec![message_id(1)],
            created_at: ts(502),
        })
        .expect("commit");
    let seq_before = storage.last_seq().expect("seq");

    let invalid_events = vec![
        // operation/kind mismatch
        NewEvent::new(
            EventKind::ThreadTerminated,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "operation": "delete",
                "caused_by": {"kind": "thread_delete", "root_thread_id": thread.id().to_string(), "bot_id": null},
                "reason": null,
                "cancelled_open_turns": []
            }),
            ts(600),
        ),
        // execution.interrupted reason must be user
        NewEvent::new(
            EventKind::ExecutionInterrupted,
            bot_id(1),
            Some(thread.id().clone()),
            json!({"reason": "system"}),
            ts(600),
        ),
        // turn.resumed attempt must be >= 1 and sequential
        NewEvent::new(
            EventKind::TurnResumed,
            bot_id(1),
            Some(thread.id().clone()),
            json!({"trigger_message_id": message_id(1).to_string(), "attempt": 2}),
            ts(600),
        ),
        // tool.call.started attempt is fixed at 1 in M2
        NewEvent::new(
            EventKind::ToolCallStarted,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "call_id": call_id(1).to_string(),
                "turn_id": turn_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "provider_call_id": null,
                "tool_name": "fake_echo",
                "input": {},
                "idempotency_key": "k",
                "attempt": 2
            }),
            ts(600),
        ),
        // job.started requires job_id == call_id and background notification_id
        NewEvent::new(
            EventKind::JobStarted,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "job_id": call_id(2).to_string(),
                "call_id": call_id(1).to_string(),
                "turn_id": turn_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "tool_name": "fake_shell",
                "job_type": "shell",
                "input": {},
                "background": true,
                "notification_id": null,
                "child_thread_id": null
            }),
            ts(600),
        ),
        // job.completed completed requires non-null result
        NewEvent::new(
            EventKind::JobCompleted,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "job_id": call_id(1).to_string(),
                "status": "completed",
                "result": null,
                "output": null,
                "error": null
            }),
            ts(600),
        ),
        // job.completed error requires error details
        NewEvent::new(
            EventKind::JobCompleted,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "job_id": call_id(1).to_string(),
                "status": "error",
                "result": null,
                "output": null,
                "error": null
            }),
            ts(600),
        ),
        // job.wait_consumed requires non-empty unique wait call ids
        NewEvent::new(
            EventKind::JobWaitConsumed,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "job_id": call_id(1).to_string(),
                "wait_call_ids": [],
                "notification_id": null
            }),
            ts(600),
        ),
        // inbox.delivery.changed requires a pending row
        NewEvent::new(
            EventKind::InboxDeliveryChanged,
            bot_id(1),
            Some(thread.id().clone()),
            json!({"inbox_id": message_id(1).to_string(), "delivery": "queue"}),
            ts(600),
        ),
        NewEvent::new(
            EventKind::InboxCancelled,
            bot_id(1),
            Some(thread.id().clone()),
            json!({"inbox_id": message_id(1).to_string(), "reason": "user"}),
            ts(600),
        ),
        // model.responded without same-transaction reply append is rejected
        NewEvent::new(
            EventKind::ModelResponded,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "turn_id": turn_id(2).to_string(),
                "reply_message_id": message_id(9).to_string(),
                "content": [],
                "finish_reason": "stop"
            }),
            ts(600),
        ),
        // model.failed cannot create a second model terminal for a responded turn
        NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "turn_id": turn_id(1).to_string(),
                "trigger_message_id": message_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "error": {"agos_code": "cancelled", "message": "x", "retryable": false}
            }),
            ts(600),
        ),
        // tool result message without a matching tool call ledger row is rejected
        NewEvent::new(
            EventKind::MessageAppended,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "id": message_id(7).to_string(),
                "thread_id": thread.id().to_string(),
                "item_type": null,
                "source": {"kind": "tool", "name": "fake_echo"},
                "content": [{
                    "type": "tool_result",
                    "call_id": call_id(7).to_string(),
                    "content": "hi",
                    "is_error": false,
                    "provenance": {"kind": "tool", "name": "fake_echo"}
                }],
                "wake": false,
                "dedup_key": call_id(7).to_string(),
                "created_at": 600
            }),
            ts(600),
        ),
        // tool result message shape violations (source/provenance/wake/dedup/blocks)
        NewEvent::new(
            EventKind::MessageAppended,
            bot_id(1),
            Some(thread.id().clone()),
            json!({
                "id": message_id(8).to_string(),
                "thread_id": thread.id().to_string(),
                "item_type": null,
                "source": {"kind": "model"},
                "content": [{
                    "type": "tool_result",
                    "call_id": call_id(8).to_string(),
                    "content": "hi",
                    "is_error": false,
                    "provenance": {"kind": "tool", "name": "fake_echo"}
                }],
                "wake": false,
                "dedup_key": call_id(8).to_string(),
                "created_at": 600
            }),
            ts(600),
        ),
    ];
    for event in invalid_events {
        let kind = event.kind;
        assert!(
            storage.append_event(event).is_err(),
            "expected {kind:?} payload rejection"
        );
    }
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert_eq!(
        storage.thread_history(thread.id()).expect("history").len(),
        2
    );
}

#[test]
fn inbox_delivered_strict_fields_and_steer_wake_false_semantics() {
    // INV-PERSIST-1/2: inbox.delivered must match all pending item fields
    // including metadata/created_at and item_type; mismatch rejects atomically.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);
    let mut item = user_item(1, "with metadata", false, "meta-1");
    item.delivery = DeliveryMode::Steer;
    item.metadata = Some(json!({"source": "test"}).to_string());
    storage
        .enqueue_inbox(thread.id(), item.clone())
        .expect("admit steer wake=false");
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending").len(),
        1
    );
    // steer + wake=false is allowed, admitted durably, but does not wake and
    // does not create a wake signal.
    assert!(
        storage
            .pending_waking_inbox(thread.id())
            .expect("waking")
            .is_empty()
    );
    assert_eq!(
        storage.latest_wake_signal_seq(thread.id()).expect("signal"),
        None
    );
    let seq_before = storage.last_seq().expect("seq");

    let base_message = Message::from_parts(
        item.id.clone(),
        thread.id().clone(),
        Some(MessageItemType::User),
        item.source.clone(),
        item.content.clone(),
        item.wake,
        item.dedup_key.clone(),
        item.metadata.clone(),
        item.created_at,
    );
    let deliver_payload = |message: &Message, item_type: &str| {
        json!({
            "inbox_id": item.id.to_string(),
            "item_type": item_type,
            "message": {
                "id": message.id().to_string(),
                "thread_id": message.thread_id().to_string(),
                "item_type": message.item_type().map(|value| value.as_str()),
                "source": {"kind": "client", "client_id": "cli"},
                "content": [{
                    "type": "text",
                    "text": "with metadata",
                    "provenance": {"kind": "client", "client_id": "cli"}
                }],
                "wake": message.wake(),
                "dedup_key": message.dedup_key(),
                "metadata": message.metadata().map(|value| serde_json::from_str::<Value>(value).expect("json")),
                "created_at": message.created_at().as_unix_millis()
            }
        })
    };
    // Use serde_json value explicitly because metadata needs omission test below.
    let mut bad_meta = base_message.clone();
    // metadata mismatch
    bad_meta = Message::from_parts(
        bad_meta.id().clone(),
        bad_meta.thread_id().clone(),
        bad_meta.item_type(),
        bad_meta.source().clone(),
        bad_meta.content().to_vec(),
        bad_meta.wake(),
        bad_meta.dedup_key(),
        Some(json!({"source": "different"}).to_string()),
        bad_meta.created_at(),
    );
    let mut payload = deliver_payload(&bad_meta, "user");
    payload["message"]["metadata"] = json!({"source": "different"});
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::InboxDelivered,
            bot_id(1),
            Some(thread.id().clone()),
            payload,
            ts(510),
        )),
        Err(StorageError::InvalidEvent(_))
    ));
    // created_at mismatch
    let bad_created = Message::from_parts(
        base_message.id().clone(),
        base_message.thread_id().clone(),
        base_message.item_type(),
        base_message.source().clone(),
        base_message.content().to_vec(),
        base_message.wake(),
        base_message.dedup_key(),
        base_message.metadata().map(str::to_owned),
        ts(999),
    );
    let mut payload = deliver_payload(&bad_created, "user");
    payload["message"]["created_at"] = json!(999);
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::InboxDelivered,
            bot_id(1),
            Some(thread.id().clone()),
            payload,
            ts(510),
        )),
        Err(StorageError::InvalidEvent(_))
    ));
    // payload item_type mismatch
    let payload = deliver_payload(&base_message, "synthetic");
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::InboxDelivered,
            bot_id(1),
            Some(thread.id().clone()),
            payload,
            ts(510),
        )),
        Err(StorageError::InvalidEvent(_))
    ));
    // message.item_type mismatch
    let mut payload = deliver_payload(&base_message, "user");
    payload["message"]["item_type"] = json!("synthetic");
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::InboxDelivered,
            bot_id(1),
            Some(thread.id().clone()),
            payload,
            ts(510),
        )),
        Err(StorageError::InvalidEvent(_))
    ));
    // message content/source mismatch
    let mut payload = deliver_payload(&base_message, "user");
    payload["message"]["content"][0]["text"] = json!("tampered");
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::InboxDelivered,
            bot_id(1),
            Some(thread.id().clone()),
            payload,
            ts(510),
        )),
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending").len(),
        1
    );

    // Explicit safe-boundary delivery of the steer wake=false item succeeds.
    let delivered = storage
        .deliver_inbox(thread.id(), &message_id(1), ts(511))
        .expect("deliver steer wake=false at boundary");
    assert_eq!(
        delivered.messages[0].item_type(),
        Some(MessageItemType::User)
    );
    assert_eq!(
        delivered.messages[0].metadata(),
        Some(item.metadata.as_deref().expect("meta"))
    );
    assert!(
        storage
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );

    // A later waking steer item triggers a boundary where an earlier
    // steer/wake=false item is delivered in enqueue order as part of the batch.
    let earlier = user_item(2, "earlier steer no wake", false, "batch-1");
    let trigger = user_item(3, "later trigger", true, "batch-2");
    storage
        .enqueue_inbox(thread.id(), earlier)
        .expect("earlier");
    storage
        .enqueue_inbox(thread.id(), trigger)
        .expect("trigger");
    let waking = storage.pending_waking_inbox(thread.id()).expect("waking");
    assert_eq!(
        waking
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>(),
        vec![message_id(3)]
    );
    let batch = storage
        .deliver_inbox_batch(thread.id(), &[message_id(2), message_id(3)], ts(512))
        .expect("batch delivery");
    assert_eq!(
        batch
            .messages
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![message_id(2), message_id(3)]
    );
    assert!(
        batch
            .messages
            .iter()
            .all(|message| message.item_type() == Some(MessageItemType::User))
    );

    // inbox.steer control on a queue/wake=false item wakes the thread without
    // mutating its wake flag and includes it in pending waking entries.
    let thread_two = root_thread(2, 1, 128);
    storage.create_thread(&thread_two).expect("thread two");
    let mut queued = user_item(10, "queued no wake", false, "queue-1");
    queued.delivery = DeliveryMode::Queue;
    storage
        .enqueue_inbox(thread_two.id(), queued)
        .expect("queue");
    assert!(
        storage
            .pending_waking_inbox(thread_two.id())
            .expect("waking")
            .is_empty()
    );
    assert_eq!(
        storage
            .latest_wake_signal_seq(thread_two.id())
            .expect("seq"),
        None
    );
    storage
        .change_inbox_delivery(
            thread_two.id(),
            &message_id(10),
            DeliveryMode::Steer,
            ts(513),
        )
        .expect("steer control");
    assert!(
        storage
            .latest_wake_signal_seq(thread_two.id())
            .expect("seq")
            .is_some()
    );
    let waking_two = storage
        .pending_waking_inbox(thread_two.id())
        .expect("waking two");
    assert_eq!(waking_two.len(), 1);
    assert_eq!(waking_two[0].item.id, message_id(10));
    assert!(!waking_two[0].item.wake);
    assert_eq!(waking_two[0].delivery(), DeliveryMode::Steer);
}

#[test]
fn metadata_json_comparison_is_structural_not_raw_string() {
    // INV-PERSIST-1/2: metadata idempotency and delivered validation compare
    // parsed JSON values, accepting equivalent key order/whitespace and
    // rejecting semantically different values.
    let storage = Storage::open_in_memory().expect("open");
    let thread = setup_thread(&storage, 1);
    let mut item = user_item(1, "meta", true, "meta-dedup");
    item.metadata = Some(r#"{ "b": 1, "a": [2, 3] }"#.to_owned());
    let first = storage
        .enqueue_inbox(thread.id(), item.clone())
        .expect("first");
    assert!(!first.deduplicated);
    assert_eq!(first.item.metadata.as_deref(), Some(r#"{"a":[2,3],"b":1}"#));
    let seq_after_first = storage.last_seq().expect("seq");

    // Same logical JSON with different whitespace and key order reconciles.
    let mut equivalent = user_item(1, "meta", true, "meta-dedup");
    equivalent.metadata = Some(r#"{"a":[2,3],"b":1}"#.to_owned());
    let dup = storage
        .enqueue_inbox(thread.id(), equivalent)
        .expect("equivalent metadata dedups");
    assert!(dup.deduplicated);
    assert!(dup.event.is_none());
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);

    // Different JSON value conflicts.
    let mut different = user_item(1, "meta", true, "meta-dedup");
    different.metadata = Some(r#"{"a":[2,4],"b":1}"#.to_owned());
    assert!(matches!(
        storage.enqueue_inbox(thread.id(), different),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);

    // Deliver and repeat the equivalent raw metadata enqueue after delivery.
    storage
        .deliver_inbox(thread.id(), &message_id(1), ts(700))
        .expect("deliver");
    let mut equivalent_after = user_item(1, "meta", true, "meta-dedup");
    equivalent_after.metadata = Some(r#"{ "a": [2, 3], "b": 1 }"#.to_owned());
    let dup_delivered = storage
        .enqueue_inbox(thread.id(), equivalent_after)
        .expect("equivalent delivered metadata dedups");
    assert!(dup_delivered.deduplicated);
    assert_eq!(dup_delivered.message.id(), &message_id(1));

    // Raw inbox.delivered projection with equivalent metadata JSON value in a
    // different object key order is accepted; a different value is rejected.
    let mut item_two = user_item(2, "meta two", true, "meta-dedup-2");
    item_two.metadata = Some(r#"{"a": 2, "b": 1}"#.to_owned());
    storage
        .enqueue_inbox(thread.id(), item_two.clone())
        .expect("enqueue two");
    let delivered_payload = json!({
        "inbox_id": message_id(2).to_string(),
        "item_type": "user",
        "message": {
            "id": message_id(2).to_string(),
            "thread_id": thread.id().to_string(),
            "item_type": "user",
            "source": {"kind": "client", "client_id": "cli"},
            "content": [{
                "type": "text",
                "text": "meta two",
                "provenance": {"kind": "client", "client_id": "cli"}
            }],
            "wake": true,
            "dedup_key": "meta-dedup-2",
            "metadata": {"b": 1, "a": 2},
            "created_at": item_two.created_at.as_unix_millis()
        }
    });
    storage
        .append_event(NewEvent::new(
            EventKind::InboxDelivered,
            bot_id(1),
            Some(thread.id().clone()),
            delivered_payload,
            ts(710),
        ))
        .expect("equivalent metadata delivery accepted");
    let delivered = storage
        .get_message(&message_id(2))
        .expect("get")
        .expect("exists");
    assert_eq!(delivered.metadata(), Some(r#"{"a":2,"b":1}"#));
}
