//! Integration tests for SQLite event log, persistence, inbox, and checkpoints.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use agos_domain::{
    Bot, BotId, ContentBlock, FinishReason, Message, MessageId, MessageSource, Provenance, Thread,
    ThreadId, Timestamp, TurnId,
};
use agos_storage::{
    CURRENT_SCHEMA_VERSION, EnqueueOutcome, EventEnvelope, EventKind, EventQuery, InboxEntry,
    ModelFailedError, ModelFailedRecord, ModelRequestRecord, ModelTraceEntry, NewEvent,
    RebuildReport, StepCheckpoint, StepCommit, Storage, StorageError,
};
use rusqlite::params;
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDb {
    dir: PathBuf,
    path: PathBuf,
}

impl TempDb {
    fn new(label: &str) -> Self {
        let unique = format!(
            "agos-storage-{label}-{}-{}",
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

const V1_MIGRATION_SQL: &str = include_str!("../migrations/0001_initial.sql");
const V2_MIGRATION_SQL: &str = include_str!("../migrations/0002_harden_event_log_triggers.sql");

fn create_v2_database(path: &Path) {
    let conn = rusqlite::Connection::open(path).expect("raw open v2");
    conn.execute_batch(V1_MIGRATION_SQL)
        .expect("apply v1 schema");
    conn.execute_batch(V2_MIGRATION_SQL)
        .expect("apply v2 schema");
    conn.execute_batch(
        "CREATE TABLE schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        );
        INSERT INTO schema_migrations (version, name) VALUES (1, '0001_initial');
        INSERT INTO schema_migrations (version, name) VALUES (2, '0002_harden_event_log_triggers');",
    )
    .expect("seed schema_migrations");
    conn.pragma_update(None, "user_version", 2_i64)
        .expect("set v2 user_version");
}

fn insert_v2_event(
    conn: &rusqlite::Connection,
    seq: i64,
    kind: &str,
    bot: &BotId,
    thread: Option<&ThreadId>,
    payload: &serde_json::Value,
    created_at: u64,
) {
    conn.execute(
        "INSERT INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            seq,
            kind,
            bot.as_str(),
            thread.map(ThreadId::as_str),
            payload.to_string(),
            i64::try_from(created_at).expect("timestamp fits i64"),
        ],
    )
    .expect("insert v2 event");
}

fn seed_v2_bot_thread_message(conn: &rusqlite::Connection, input: &Message) {
    let bot_one = bot_id(1);
    let thread_one = thread_id(1);
    insert_v2_event(
        conn,
        1,
        "bot.created",
        &bot_one,
        None,
        &json!({"name": "assistant"}),
        100,
    );
    insert_v2_event(
        conn,
        2,
        "thread.created",
        &bot_one,
        Some(&thread_one),
        &json!({"title": "main"}),
        101,
    );
    insert_v2_event(
        conn,
        3,
        "message.enqueued",
        &bot_one,
        Some(&thread_one),
        &json!({
            "id": input.id().to_string(),
            "thread_id": input.thread_id().to_string(),
            "source": {"kind": "client", "client_id": "cli"},
            "content": [{
                "type": "text",
                "text": "hello",
                "provenance": {"kind": "client", "client_id": "cli"}
            }],
            "wake": true,
            "dedup_key": "dedup-1",
            "created_at": 102
        }),
        102,
    );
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

fn ts(millis: u64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

fn bot(n: u16, name: Option<&str>, created_at: u64) -> Bot {
    Bot::new(bot_id(n), name.map(str::to_owned), ts(created_at))
}

fn thread(n: u16, bot_n: u16, title: Option<&str>, created_at: u64) -> Thread {
    Thread::new(
        thread_id(n),
        bot_id(bot_n),
        title.map(str::to_owned),
        ts(created_at),
    )
}

fn user_message(
    id: u16,
    thread: &ThreadId,
    text: &str,
    wake: bool,
    dedup_key: &str,
    created_at: u64,
) -> Message {
    Message::new(
        message_id(id),
        thread.clone(),
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        wake,
        dedup_key,
        ts(created_at),
    )
}

fn model_reply(id: u16, thread: &ThreadId, text: &str, created_at: u64) -> Message {
    Message::new(
        message_id(id),
        thread.clone(),
        MessageSource::Model,
        vec![ContentBlock::text(
            text,
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script-1".to_owned(),
            },
        )],
        true,
        format!("reply-{id}"),
        ts(created_at),
    )
}

fn setup_thread(storage: &Storage, bot_n: u16, thread_n: u16) {
    storage
        .create_bot(&bot(bot_n, Some("assistant"), 100 + u64::from(bot_n)))
        .expect("create bot");
    storage
        .create_thread(&thread(
            thread_n,
            bot_n,
            Some("main"),
            200 + u64::from(thread_n),
        ))
        .expect("create thread");
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    last_seq: u64,
    events: Vec<EventEnvelope>,
    bots: Vec<Bot>,
    threads: Vec<Thread>,
    history: Vec<Message>,
    inbox: Vec<InboxEntry>,
    pending: Vec<InboxEntry>,
    trace: Vec<ModelTraceEntry>,
    checkpoints: Vec<StepCheckpoint>,
}

fn snapshot(storage: &Storage, bot_id: &BotId, thread_id: &ThreadId) -> Snapshot {
    Snapshot {
        last_seq: storage.last_seq().expect("last seq"),
        events: storage.read_events(&EventQuery::default()).expect("events"),
        bots: storage.list_bots().expect("bots"),
        threads: storage.list_threads(bot_id).expect("threads"),
        history: storage.thread_history(thread_id).expect("history"),
        inbox: storage.inbox(thread_id).expect("inbox"),
        pending: storage.inbox_pending(thread_id).expect("pending"),
        trace: storage.model_trace(thread_id).expect("trace"),
        checkpoints: storage.checkpoints(thread_id).expect("checkpoints"),
    }
}

#[test]
fn init_migration_wal_full_and_schema_version_reject_newer_database() {
    let temp = TempDb::new("init");
    let storage = Storage::open(&temp.path).expect("open storage");
    assert_eq!(
        storage.schema_version().expect("schema version"),
        CURRENT_SCHEMA_VERSION
    );
    let pragmas = storage.pragmas().expect("pragmas");
    assert_eq!(pragmas.journal_mode.to_ascii_lowercase(), "wal");
    assert_eq!(pragmas.synchronous, 2, "synchronous must be FULL");
    assert_eq!(pragmas.recursive_triggers, 1);
    assert!(
        storage
            .read_events(&EventQuery::default())
            .expect("events")
            .is_empty()
    );
    drop(storage);

    let reopened = Storage::open(&temp.path).expect("reopen storage");
    assert_eq!(
        reopened.schema_version().expect("schema version"),
        CURRENT_SCHEMA_VERSION
    );

    let newer = TempDb::new("newer");
    {
        let conn = rusqlite::Connection::open(&newer.path).expect("raw open");
        conn.execute_batch("PRAGMA user_version = 99;")
            .expect("set newer schema version");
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
fn migration_rejects_negative_and_corrupt_versions_without_mutating_database() {
    // Negative user_version.
    let negative = TempDb::new("negative");
    {
        let conn = rusqlite::Connection::open(&negative.path).expect("raw open");
        conn.pragma_update(None, "user_version", -1_i64)
            .expect("set negative version");
    }
    match Storage::open(&negative.path) {
        Err(StorageError::InvalidSchemaVersion(found)) => assert_eq!(found, -1),
        other => panic!("expected invalid schema version, got {other:?}"),
    }
    let raw = rusqlite::Connection::open(&negative.path).expect("raw open");
    let version: i64 = raw
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("user version");
    assert_eq!(version, -1);
    assert_eq!(table_count(&raw, "schema_migrations"), 0);
    assert_ne!(journal_mode(&raw).to_ascii_lowercase(), "wal");
    drop(raw);

    // Non-zero version with missing schema_migrations table.
    let missing_metadata = TempDb::new("missing-metadata");
    {
        let conn = rusqlite::Connection::open(&missing_metadata.path).expect("raw open");
        conn.execute_batch("PRAGMA user_version = 1;")
            .expect("set version");
    }
    match Storage::open(&missing_metadata.path) {
        Err(StorageError::InconsistentSchema(_)) => {}
        other => panic!("expected inconsistent schema, got {other:?}"),
    }
    let raw = rusqlite::Connection::open(&missing_metadata.path).expect("raw open");
    assert_eq!(table_count(&raw, "schema_migrations"), 0);
    assert_eq!(table_count(&raw, "event_log"), 0);
    let version: i64 = raw
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("user version");
    assert_eq!(version, 1);
    assert_ne!(journal_mode(&raw).to_ascii_lowercase(), "wal");
    drop(raw);

    // Non-zero version with mismatched schema_migrations metadata.
    let mismatched_metadata = TempDb::new("mismatched-metadata");
    {
        let conn = rusqlite::Connection::open(&mismatched_metadata.path).expect("raw open");
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL);
             INSERT INTO schema_migrations (version, name) VALUES (1, 'wrong_name');
             PRAGMA user_version = 1;",
        )
        .expect("seed corrupt metadata");
    }
    match Storage::open(&mismatched_metadata.path) {
        Err(StorageError::InconsistentSchema(_)) => {}
        other => panic!("expected inconsistent schema, got {other:?}"),
    }
    let raw = rusqlite::Connection::open(&mismatched_metadata.path).expect("raw open");
    assert_eq!(table_count(&raw, "event_log"), 0);
    let name: String = raw
        .query_row(
            "SELECT name FROM schema_migrations WHERE version = 1",
            [],
            |row| row.get(0),
        )
        .expect("metadata row");
    assert_eq!(name, "wrong_name");
    drop(raw);

    // Version zero with stray schema tables but no migration metadata.
    let stray_tables = TempDb::new("stray-tables");
    {
        let conn = rusqlite::Connection::open(&stray_tables.path).expect("raw open");
        conn.execute_batch("CREATE TABLE stray (id INTEGER PRIMARY KEY);")
            .expect("create stray table");
    }
    match Storage::open(&stray_tables.path) {
        Err(StorageError::InconsistentSchema(_)) => {}
        other => panic!("expected inconsistent schema, got {other:?}"),
    }
    let raw = rusqlite::Connection::open(&stray_tables.path).expect("raw open");
    assert_eq!(table_count(&raw, "schema_migrations"), 0);
    assert_eq!(table_count(&raw, "event_log"), 0);
}

#[test]
fn append_and_read_events_have_monotonic_global_seq_and_filters() {
    let storage = Storage::open_in_memory().expect("open storage");
    let bot = bot(1, Some("assistant"), 100);
    let thread = thread(1, 1, Some("main"), 101);
    let e_bot = storage.create_bot(&bot).expect("create bot");
    let e_thread = storage.create_thread(&thread).expect("create thread");
    assert_eq!(e_bot.seq, 1);
    assert_eq!(e_bot.kind, EventKind::BotCreated);
    assert_eq!(e_bot.thread_id, None);
    assert_eq!(e_thread.seq, 2);
    assert_eq!(e_thread.kind, EventKind::ThreadCreated);
    assert_eq!(e_thread.bot_id, *bot.id());

    let input = user_message(1, thread.id(), "hello", true, "dedup-1", 102);
    let enqueued = storage.enqueue_message(&input).expect("enqueue");
    assert!(!enqueued.deduplicated);
    assert_eq!(enqueued.message, input);
    let e_enqueue = enqueued.event.expect("enqueue event");
    assert_eq!(e_enqueue.seq, 3);
    assert_eq!(e_enqueue.kind, EventKind::MessageEnqueued);

    let request = storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: message_id(2),
            message_ids: vec![input.id().clone()],
            created_at: ts(103),
        })
        .expect("record model request");
    assert_eq!(request.seq, 4);
    assert_eq!(request.kind, EventKind::ModelRequested);

    let reply = model_reply(2, thread.id(), "hi", 105);
    let commit = storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply,
            finish_reason: FinishReason::Stop,
            usage: Some(json!({"input_tokens": 3, "output_tokens": 1})),
            consumed_message_ids: vec![input.id().clone()],
            created_at: ts(106),
        })
        .expect("commit step");
    assert_eq!(commit.appended_messages.len(), 1);
    assert_eq!(commit.appended_messages[0].seq, 5);
    assert_eq!(commit.appended_messages[0].kind, EventKind::MessageAppended);
    assert_eq!(commit.model_responded.seq, 6);
    assert_eq!(commit.model_responded.kind, EventKind::ModelResponded);
    assert_eq!(commit.reply_appended.seq, 7);
    assert_eq!(commit.reply_appended.kind, EventKind::MessageAppended);
    assert_eq!(commit.inbox_consumed.as_ref().expect("consumed").seq, 8);
    assert_eq!(commit.step_checkpointed.seq, 9);
    assert_eq!(commit.step_checkpointed.kind, EventKind::StepCheckpointed);

    let all = storage
        .read_events(&EventQuery::default())
        .expect("read all events");
    let seqs: Vec<u64> = all.iter().map(|event| event.seq).collect();
    assert_eq!(seqs, (1..=9).collect::<Vec<_>>());
    let kinds: Vec<EventKind> = all.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        vec![
            EventKind::BotCreated,
            EventKind::ThreadCreated,
            EventKind::MessageEnqueued,
            EventKind::ModelRequested,
            EventKind::MessageAppended,
            EventKind::ModelResponded,
            EventKind::MessageAppended,
            EventKind::InboxConsumed,
            EventKind::StepCheckpointed,
        ]
    );
    assert_eq!(storage.last_seq().expect("last seq"), 9);

    let thread_events = storage
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("thread events");
    assert_eq!(thread_events.len(), 8);
    assert!(
        thread_events
            .iter()
            .all(|event| event.thread_id.as_ref() == Some(thread.id()))
    );

    let bot_events = storage
        .read_events(&EventQuery {
            bot_id: Some(bot.id().clone()),
            ..EventQuery::default()
        })
        .expect("bot events");
    assert_eq!(bot_events.len(), 9);

    let paged = storage
        .read_events(&EventQuery {
            after_seq: Some(5),
            limit: Some(2),
            ..EventQuery::default()
        })
        .expect("paged events");
    assert_eq!(
        paged.iter().map(|event| event.seq).collect::<Vec<_>>(),
        vec![6, 7]
    );

    let fifth = storage.get_event(5).expect("get event").expect("event 5");
    assert_eq!(fifth, all[4]);
    assert!(storage.get_event(99).expect("missing event").is_none());
}

#[test]
fn reopen_preserves_projection_views_and_unconsumed_inbox() {
    // INV-PERSIST-1: persisted state is only visible after its event commits; the
    // event log read on reopen contains the committed events for every view.
    // INV-PERSIST-3: unconsumed inbox messages survive a clean restart in the M1 scope.
    let temp = TempDb::new("reopen");
    let thread = thread(1, 1, Some("main"), 101);
    let input = user_message(1, thread.id(), "first", true, "dup-1", 102);
    let pending = user_message(2, thread.id(), "later", false, "dup-2", 103);
    let reply = model_reply(3, thread.id(), "reply", 106);
    let before = {
        let storage = Storage::open(&temp.path).expect("open storage");
        storage
            .create_bot(&bot(1, Some("assistant"), 100))
            .expect("create bot");
        storage.create_thread(&thread).expect("create thread");
        storage.enqueue_message(&input).expect("enqueue first");
        let enqueued_later = storage.enqueue_message(&pending).expect("enqueue second");
        assert!(enqueued_later.event.is_some());
        storage
            .record_model_request(ModelRequestRecord {
                thread_id: thread.id().clone(),
                turn_id: turn_id(1),
                trigger_message_id: input.id().clone(),
                reply_message_id: message_id(3),
                message_ids: vec![input.id().clone()],
                created_at: ts(104),
            })
            .expect("record request");
        storage
            .commit_step(StepCommit {
                thread_id: thread.id().clone(),
                turn_id: turn_id(1),
                reply,
                finish_reason: FinishReason::Stop,
                usage: None,
                consumed_message_ids: vec![input.id().clone()],
                created_at: ts(107),
            })
            .expect("commit step");
        let snap = snapshot(&storage, &bot_id(1), thread.id());
        assert_eq!(snap.pending.len(), 1);
        assert_eq!(snap.pending[0].message, pending);
        assert!(!snap.pending[0].consumed);
        snap
    };

    let storage = Storage::open(&temp.path).expect("reopen storage");
    let after = snapshot(&storage, &bot_id(1), thread.id());
    assert_eq!(after, before);
    assert_eq!(after.pending.len(), 1);
    assert_eq!(after.pending[0].message.id(), pending.id());
    assert!(!after.pending[0].message.wake());
    let first_entry = after
        .inbox
        .iter()
        .find(|entry| entry.message.id() == input.id())
        .expect("consumed entry");
    assert!(first_entry.consumed);
    assert!(first_entry.consumed_seq.is_some());

    let last_seq = storage.last_seq().expect("last seq");
    let duplicate = storage
        .enqueue_message(&user_message(
            9,
            thread.id(),
            "duplicate after restart",
            true,
            "dup-1",
            200,
        ))
        .expect("dedup after reopen");
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.message, input);
    assert!(duplicate.event.is_none());
    assert_eq!(storage.last_seq().expect("last seq"), last_seq);

    let new_message = storage
        .enqueue_message(&user_message(4, thread.id(), "new", true, "dup-4", 201))
        .expect("enqueue new");
    assert!(!new_message.deduplicated);
    assert_eq!(new_message.event.expect("event").seq, last_seq + 1);
}

#[test]
fn projection_rebuild_is_equivalent_and_survives_reopen() {
    // INV-PERSIST-2: all derived views can be rebuilt solely from the event log.
    let temp = TempDb::new("rebuild");
    let thread = thread(1, 1, Some("main"), 101);
    let input = user_message(1, thread.id(), "hello", true, "dedup-1", 102);
    let pending = user_message(2, thread.id(), "pending", false, "dedup-2", 103);
    let reply = model_reply(3, thread.id(), "world", 106);

    let storage = Storage::open(&temp.path).expect("open storage");
    storage
        .create_bot(&bot(1, Some("assistant"), 100))
        .expect("create bot");
    storage.create_thread(&thread).expect("create thread");
    storage.enqueue_message(&input).expect("enqueue input");
    storage.enqueue_message(&pending).expect("enqueue pending");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: message_id(3),
            message_ids: vec![input.id().clone()],
            created_at: ts(104),
        })
        .expect("request");
    storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply,
            finish_reason: FinishReason::Stop,
            usage: Some(json!({"total_tokens": 7})),
            consumed_message_ids: vec![input.id().clone()],
            created_at: ts(107),
        })
        .expect("commit step");

    let before = snapshot(&storage, &bot_id(1), thread.id());
    let report: RebuildReport = storage.rebuild_projections().expect("rebuild");
    assert_eq!(report.events_replayed, before.last_seq);
    let after = snapshot(&storage, &bot_id(1), thread.id());
    assert_eq!(after, before);
    drop(storage);

    let reopened = Storage::open(&temp.path).expect("reopen");
    assert_eq!(snapshot(&reopened, &bot_id(1), thread.id()), before);
    let report = reopened
        .rebuild_projections()
        .expect("rebuild after reopen");
    assert_eq!(report.events_replayed, before.last_seq);
    assert_eq!(snapshot(&reopened, &bot_id(1), thread.id()), before);
}

#[test]
fn dedup_by_thread_and_dedup_key_returns_original_without_appending_event() {
    // INV-PROTO-5: duplicate (thread_id, dedup_key) sends append no event or message.
    let storage = Storage::open_in_memory().expect("open storage");
    storage
        .create_bot(&bot(1, Some("assistant"), 100))
        .expect("create bot");
    let thread_one = thread(1, 1, Some("one"), 101);
    let thread_two = thread(2, 1, Some("two"), 102);
    storage.create_thread(&thread_one).expect("thread one");
    storage.create_thread(&thread_two).expect("thread two");

    let original = user_message(1, thread_one.id(), "hello", true, "key-1", 103);
    let first: EnqueueOutcome = storage.enqueue_message(&original).expect("first enqueue");
    assert!(!first.deduplicated);
    assert!(first.event.is_some());
    let seq_after_first = storage.last_seq().expect("last seq");

    let duplicate = user_message(2, thread_one.id(), "different body", true, "key-1", 104);
    let second = storage
        .enqueue_message(&duplicate)
        .expect("duplicate enqueue");
    assert!(second.deduplicated);
    assert_eq!(second.message, original);
    assert!(second.event.is_none());
    assert_eq!(storage.last_seq().expect("last seq"), seq_after_first);
    let pending = storage
        .inbox_pending(thread_one.id())
        .expect("pending inbox");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].message, original);

    let accepted_other_thread = storage
        .enqueue_message(&user_message(
            3,
            thread_two.id(),
            "same key other thread",
            true,
            "key-1",
            105,
        ))
        .expect("other thread");
    assert!(!accepted_other_thread.deduplicated);
    assert_eq!(
        accepted_other_thread.event.expect("event").seq,
        seq_after_first + 1
    );

    let empty_one = storage
        .enqueue_message(&user_message(4, thread_one.id(), "a", true, "", 106))
        .expect("empty key one");
    let empty_two = storage
        .enqueue_message(&user_message(5, thread_one.id(), "b", true, "", 107))
        .expect("empty key two");
    assert!(!empty_one.deduplicated);
    assert!(!empty_two.deduplicated);
    let seq_before_empty_retry = storage.last_seq().expect("last seq");
    let empty_retry = storage
        .enqueue_message(&user_message(4, thread_one.id(), "a", true, "", 108))
        .expect("empty key retry");
    assert!(empty_retry.deduplicated);
    assert_eq!(empty_retry.message, empty_one.message);
    assert!(empty_retry.event.is_none());
    assert_eq!(
        storage.last_seq().expect("last seq"),
        seq_before_empty_retry
    );
    assert_eq!(
        storage
            .inbox_pending(thread_one.id())
            .expect("pending")
            .len(),
        3
    );
}

#[test]
fn invalid_and_duplicate_events_are_rejected_atomically() {
    // INV-PERSIST-1: rejected writes append no event and expose no projection change.
    let storage = Storage::open_in_memory().expect("open storage");
    let bot_one = bot(1, Some("assistant"), 100);
    let thread_one = thread(1, 1, Some("main"), 101);
    storage.create_bot(&bot_one).expect("create bot");
    storage.create_thread(&thread_one).expect("create thread");
    let seq_before = storage.last_seq().expect("last seq");

    match storage.create_bot(&bot_one) {
        Err(StorageError::Conflict(_)) => {}
        other => panic!("expected duplicate bot conflict, got {other:?}"),
    }
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);

    match storage.create_thread(&thread_one) {
        Err(StorageError::Conflict(_)) => {}
        other => panic!("expected duplicate thread conflict, got {other:?}"),
    }
    let missing_bot_thread = thread(2, 99, None, 102);
    match storage.create_thread(&missing_bot_thread) {
        Err(StorageError::NotFound { entity, .. }) => assert_eq!(entity, "bot"),
        other => panic!("expected missing bot error, got {other:?}"),
    }
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);

    let bad_payload = storage.append_event(NewEvent::new(
        EventKind::BotCreated,
        bot_id(2),
        None,
        json!({"name": 123}),
        ts(103),
    ));
    assert!(matches!(bad_payload, Err(StorageError::InvalidEvent(_))));
    let bot_with_thread = storage.append_event(NewEvent::new(
        EventKind::BotCreated,
        bot_id(2),
        Some(thread_one.id().clone()),
        json!({"name": "unexpected"}),
        ts(103),
    ));
    assert!(matches!(
        bot_with_thread,
        Err(StorageError::InvalidEvent(_))
    ));
    assert!(storage.get_bot(&bot_id(2)).expect("bot lookup").is_none());
    let missing_thread = storage.append_event(NewEvent::new(
        EventKind::MessageEnqueued,
        bot_id(1),
        None,
        json!({"id": "x"}),
        ts(104),
    ));
    assert!(matches!(missing_thread, Err(StorageError::InvalidEvent(_))));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);

    let input = user_message(1, thread_one.id(), "hello", true, "dedup-1", 105);
    storage.enqueue_message(&input).expect("enqueue");
    let duplicate_payload = json!({
        "id": input.id().to_string(),
        "thread_id": thread_one.id().to_string(),
        "source": {"kind": "user"},
        "content": [{"type": "text", "text": "different", "provenance": {"kind": "user"}}],
        "wake": true,
        "dedup_key": "other-key",
        "created_at": 106
    });
    let duplicate_event = storage.append_event(NewEvent::new(
        EventKind::MessageEnqueued,
        bot_id(1),
        Some(thread_one.id().clone()),
        duplicate_payload,
        ts(106),
    ));
    assert!(matches!(duplicate_event, Err(StorageError::Conflict(_))));

    storage.append_message(&input).expect("append message");
    let duplicate_append = storage.append_message(&input);
    assert!(matches!(duplicate_append, Err(StorageError::Conflict(_))));

    let bad_consume = storage.append_event(NewEvent::new(
        EventKind::InboxConsumed,
        bot_id(1),
        Some(thread_one.id().clone()),
        json!({"message_ids": [message_id(99).to_string()]}),
        ts(107),
    ));
    assert!(matches!(bad_consume, Err(StorageError::InvalidEvent(_))));

    let seq_before_commit = storage.last_seq().expect("last seq");
    let reply = model_reply(2, thread_one.id(), "reply", 108);
    let failed_commit = storage.commit_step(StepCommit {
        thread_id: thread_one.id().clone(),
        turn_id: turn_id(1),
        reply: reply.clone(),
        finish_reason: FinishReason::Stop,
        usage: None,
        consumed_message_ids: vec![message_id(99)],
        created_at: ts(109),
    });
    assert!(matches!(failed_commit, Err(StorageError::InvalidEvent(_))));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before_commit);
    let duplicate_consumed = storage.commit_step(StepCommit {
        thread_id: thread_one.id().clone(),
        turn_id: turn_id(1),
        reply: reply.clone(),
        finish_reason: FinishReason::Stop,
        usage: None,
        consumed_message_ids: vec![input.id().clone(), input.id().clone()],
        created_at: ts(109),
    });
    assert!(matches!(
        duplicate_consumed,
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before_commit);
    assert!(
        storage
            .thread_history(thread_one.id())
            .expect("history")
            .iter()
            .all(|message| message != &reply)
    );
    assert!(
        storage
            .latest_checkpoint(thread_one.id())
            .expect("checkpoint")
            .is_none()
    );
    let pending = storage
        .inbox_pending(thread_one.id())
        .expect("pending inbox");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].message, input);

    let bad_identity = storage.append_event(NewEvent::new(
        EventKind::ThreadCreated,
        bot_id(1),
        None,
        json!({"title": "no thread"}),
        ts(110),
    ));
    assert!(matches!(bad_identity, Err(StorageError::InvalidEvent(_))));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before_commit);
}

#[test]
fn inbox_consumption_history_trace_and_checkpoint_round_trip() {
    // INV-THREAD-7: persisted messages keep mandatory source and block provenance.
    // INV-THREAD-8: committed canonical history prefixes stay stable as history appends.
    let storage = Storage::open_in_memory().expect("open storage");
    storage
        .create_bot(&bot(1, Some("assistant"), 100))
        .expect("create bot");
    let thread = thread(1, 1, Some("main"), 101);
    storage.create_thread(&thread).expect("create thread");

    let first = user_message(1, thread.id(), "one", true, "dedup-1", 102);
    let second = user_message(2, thread.id(), "two", false, "dedup-2", 103);
    let third = user_message(3, thread.id(), "three", true, "dedup-3", 104);
    for message in [&first, &second, &third] {
        storage.enqueue_message(message).expect("enqueue");
    }
    let pending = storage.inbox_pending(thread.id()).expect("pending");
    assert_eq!(
        pending
            .iter()
            .map(|entry| entry.message.id().clone())
            .collect::<Vec<_>>(),
        vec![first.id().clone(), second.id().clone(), third.id().clone()]
    );
    assert!(!pending[1].message.wake());

    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: first.id().clone(),
            reply_message_id: message_id(4),
            message_ids: vec![first.id().clone(), second.id().clone()],
            created_at: ts(105),
        })
        .expect("request");
    let reply_one = model_reply(4, thread.id(), "response one", 106);
    let first_commit = storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply: reply_one.clone(),
            finish_reason: FinishReason::Stop,
            usage: Some(json!({"total_tokens": 5})),
            consumed_message_ids: vec![first.id().clone(), second.id().clone()],
            created_at: ts(107),
        })
        .expect("commit first step");
    assert_eq!(first_commit.appended_messages.len(), 2);
    assert_eq!(
        first_commit
            .appended_messages
            .iter()
            .map(|event| event.seq)
            .collect::<Vec<_>>(),
        vec![7, 8]
    );

    let pending = storage.inbox_pending(thread.id()).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].message, third);
    let inbox = storage.inbox(thread.id()).expect("inbox");
    assert!(inbox[0].consumed && inbox[1].consumed && !inbox[2].consumed);
    assert!(inbox[0].consumed_seq.is_some());

    let history = storage.thread_history(thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![
            first.id().clone(),
            second.id().clone(),
            reply_one.id().clone()
        ]
    );
    assert_eq!(
        history[0].source(),
        &MessageSource::Client {
            client_id: "cli".to_owned()
        }
    );
    assert_eq!(
        history[0].content()[0].provenance(),
        &Provenance::Client {
            client_id: "cli".to_owned()
        }
    );
    assert_eq!(history[2].source(), &MessageSource::Model);
    assert_eq!(
        history[2].content()[0].provenance(),
        &Provenance::Model {
            driver: "mock".to_owned(),
            model: "script-1".to_owned()
        }
    );

    let trace = storage.model_trace(thread.id()).expect("trace");
    assert_eq!(trace.len(), 2);
    match (&trace[0], &trace[1]) {
        (ModelTraceEntry::Request(request), ModelTraceEntry::Response(response)) => {
            assert_eq!(request.turn_id, turn_id(1));
            assert_eq!(request.trigger_message_id, *first.id());
            assert_eq!(request.reply_message_id, *reply_one.id());
            assert_eq!(
                request.message_ids,
                vec![first.id().clone(), second.id().clone()]
            );
            assert_eq!(response.turn_id, turn_id(1));
            assert_eq!(response.reply_message_id, reply_one.id().clone());
            assert_eq!(response.finish_reason, FinishReason::Stop);
            assert_eq!(response.content, reply_one.content());
            assert_eq!(response.usage, Some(json!({"total_tokens": 5})));
        }
        other => panic!("unexpected model trace order: {other:?}"),
    }

    let checkpoint = storage
        .latest_checkpoint(thread.id())
        .expect("checkpoint")
        .expect("checkpoint exists");
    assert_eq!(checkpoint.turn_id, turn_id(1));
    assert_eq!(checkpoint.reply_message_id, reply_one.id().clone());
    assert_eq!(
        checkpoint.consumed_message_ids,
        vec![first.id().clone(), second.id().clone()]
    );

    let prefix = history.clone();
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(2),
            trigger_message_id: third.id().clone(),
            reply_message_id: message_id(5),
            message_ids: vec![third.id().clone()],
            created_at: ts(108),
        })
        .expect("second request");
    let reply_two = model_reply(5, thread.id(), "response two", 109);
    storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(2),
            reply: reply_two.clone(),
            finish_reason: FinishReason::Length,
            usage: None,
            consumed_message_ids: vec![third.id().clone()],
            created_at: ts(110),
        })
        .expect("commit second step");
    let history_after = storage.thread_history(thread.id()).expect("history");
    assert_eq!(history_after.len(), prefix.len() + 2);
    assert_eq!(&history_after[..prefix.len()], prefix.as_slice());
    assert_eq!(history_after[prefix.len()], third);
    assert_eq!(history_after[prefix.len() + 1], reply_two);
    assert!(
        storage
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );
    let checkpoints = storage.checkpoints(thread.id()).expect("checkpoints");
    assert_eq!(checkpoints.len(), 2);
    let latest = storage
        .latest_checkpoint(thread.id())
        .expect("latest")
        .expect("latest exists");
    assert_eq!(latest.turn_id, turn_id(2));
    assert_eq!(&latest.reply_message_id, reply_two.id());
    assert_eq!(latest.consumed_message_ids, vec![third.id().clone()]);
    let trace = storage.model_trace(thread.id()).expect("trace");
    let trace_seqs: Vec<u64> = trace.iter().map(ModelTraceEntry::seq).collect();
    assert!(trace_seqs.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(trace.len(), 4);
}

#[test]
fn append_message_is_append_only_and_visible_in_history() {
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread = thread(1, 1, Some("main"), 201);
    let message = model_reply(7, thread.id(), "manual append", 300);
    let event = storage.append_message(&message).expect("append message");
    assert_eq!(event.kind, EventKind::MessageAppended);
    assert_eq!(
        storage.thread_history(thread.id()).expect("history"),
        vec![message.clone()]
    );
    assert_eq!(
        storage.get_message(message.id()).expect("get message"),
        Some(message.clone())
    );
    match storage.append_message(&message) {
        Err(StorageError::Conflict(_)) => {}
        other => panic!("expected duplicate append conflict, got {other:?}"),
    }
}

#[test]
fn commit_step_preserves_consumption_order_and_prior_request_order() {
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread = thread(1, 1, Some("main"), 201);
    let first = user_message(1, thread.id(), "one", true, "d1", 300);
    let second = user_message(2, thread.id(), "two", true, "d2", 301);
    storage.enqueue_message(&first).expect("enqueue first");
    storage.enqueue_message(&second).expect("enqueue second");
    let request = storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: second.id().clone(),
            reply_message_id: message_id(3),
            message_ids: vec![first.id().clone(), second.id().clone()],
            created_at: ts(302),
        })
        .expect("record request");
    assert_eq!(request.seq, 5);
    let reply = model_reply(3, thread.id(), "reply", 303);
    let commit = storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply: reply.clone(),
            finish_reason: FinishReason::Stop,
            usage: None,
            consumed_message_ids: vec![second.id().clone(), first.id().clone()],
            created_at: ts(304),
        })
        .expect("commit step");
    assert_eq!(
        commit
            .appended_messages
            .iter()
            .map(|event| event.seq)
            .collect::<Vec<_>>(),
        vec![6, 7]
    );
    assert_eq!(commit.model_responded.seq, 8);
    assert_eq!(commit.reply_appended.seq, 9);
    assert_eq!(commit.inbox_consumed.as_ref().expect("consumed").seq, 10);
    assert_eq!(commit.step_checkpointed.seq, 11);
    assert!(request.seq < commit.appended_messages[0].seq);
    assert!(commit.model_responded.seq < commit.reply_appended.seq);
    assert!(commit.reply_appended.seq < commit.inbox_consumed.as_ref().expect("consumed").seq);
    assert!(commit.inbox_consumed.as_ref().expect("consumed").seq < commit.step_checkpointed.seq);

    let history = storage.thread_history(thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![second.id().clone(), first.id().clone(), reply.id().clone()]
    );
    let checkpoint = storage
        .latest_checkpoint(thread.id())
        .expect("latest")
        .expect("checkpoint");
    assert_eq!(
        checkpoint.consumed_message_ids,
        vec![second.id().clone(), first.id().clone()]
    );
    let trace = storage.model_trace(thread.id()).expect("trace");
    assert_eq!(trace.len(), 2);
    assert!(trace[0].seq() < trace[1].seq());
    match (&trace[0], &trace[1]) {
        (ModelTraceEntry::Request(request_entry), ModelTraceEntry::Response(response_entry)) => {
            assert_eq!(request_entry.seq, request.seq);
            assert_eq!(response_entry.seq, commit.model_responded.seq);
        }
        other => panic!("unexpected trace: {other:?}"),
    }
}

#[test]
fn mid_transaction_commit_rollback_leaves_no_partial_events_or_projections() {
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread = thread(1, 1, Some("main"), 201);
    let input = user_message(1, thread.id(), "input", true, "d1", 300);
    storage.enqueue_message(&input).expect("enqueue");
    let reply = model_reply(2, thread.id(), "already appended", 301);
    storage.append_message(&reply).expect("append reply");
    let seq_before = storage.last_seq().expect("last seq");

    let error = storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply: reply.clone(),
            finish_reason: FinishReason::Stop,
            usage: None,
            consumed_message_ids: vec![input.id().clone()],
            created_at: ts(302),
        })
        .expect_err("duplicate reply must fail commit after earlier events were appended");
    assert!(matches!(error, StorageError::Conflict(_)));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);
    assert_eq!(
        storage.thread_history(thread.id()).expect("history"),
        vec![reply]
    );
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending"),
        vec![InboxEntry {
            enqueue_seq: 3,
            bot_id: bot_id(1),
            message: input.clone(),
            consumed: false,
            consumed_seq: None,
        }]
    );
    assert!(storage.model_trace(thread.id()).expect("trace").is_empty());
    assert!(
        storage
            .checkpoints(thread.id())
            .expect("checkpoints")
            .is_empty()
    );
}

#[test]
fn commit_step_rejects_already_consumed_message_and_rolls_back() {
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread = thread(1, 1, Some("main"), 201);
    let first = user_message(1, thread.id(), "one", true, "d1", 300);
    let second = user_message(2, thread.id(), "two", true, "d2", 301);
    storage.enqueue_message(&first).expect("enqueue first");
    storage.enqueue_message(&second).expect("enqueue second");
    storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            reply: model_reply(3, thread.id(), "reply one", 302),
            finish_reason: FinishReason::Stop,
            usage: None,
            consumed_message_ids: vec![first.id().clone()],
            created_at: ts(303),
        })
        .expect("first commit");
    let history_before = storage.thread_history(thread.id()).expect("history");
    let checkpoints_before = storage.checkpoints(thread.id()).expect("checkpoints");
    let trace_before = storage.model_trace(thread.id()).expect("trace");
    let seq_before = storage.last_seq().expect("last seq");

    let error = storage
        .commit_step(StepCommit {
            thread_id: thread.id().clone(),
            turn_id: turn_id(2),
            reply: model_reply(4, thread.id(), "reply two", 304),
            finish_reason: FinishReason::Stop,
            usage: None,
            consumed_message_ids: vec![first.id().clone()],
            created_at: ts(305),
        })
        .expect_err("already consumed message must be rejected");
    assert!(matches!(error, StorageError::Conflict(_)));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);
    assert_eq!(
        storage.thread_history(thread.id()).expect("history"),
        history_before
    );
    assert_eq!(
        storage.checkpoints(thread.id()).expect("checkpoints"),
        checkpoints_before
    );
    assert_eq!(
        storage.model_trace(thread.id()).expect("trace"),
        trace_before
    );
    let pending = storage.inbox_pending(thread.id()).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].message, second);
}

#[test]
fn direct_invalid_checkpoint_source_and_block_are_rejected() {
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread = thread(1, 1, Some("main"), 201);
    let seq_before = storage.last_seq().expect("last seq");

    let base_message = |source: serde_json::Value, content: serde_json::Value| {
        json!({
            "id": message_id(1).to_string(),
            "thread_id": thread.id().to_string(),
            "source": source,
            "content": content,
            "wake": true,
            "dedup_key": "d1",
            "created_at": 300,
        })
    };
    let bad_source = storage.append_event(NewEvent::new(
        EventKind::MessageEnqueued,
        bot_id(1),
        Some(thread.id().clone()),
        base_message(
            json!({"kind": "bogus"}),
            json!([{"type": "text", "text": "hi", "provenance": {"kind": "user"}}]),
        ),
        ts(300),
    ));
    assert!(matches!(bad_source, Err(StorageError::InvalidEvent(_))));
    let bad_block = storage.append_event(NewEvent::new(
        EventKind::MessageEnqueued,
        bot_id(1),
        Some(thread.id().clone()),
        base_message(
            json!({"kind": "user"}),
            json!([{"type": "image", "url": "https://example.invalid"}]),
        ),
        ts(300),
    ));
    assert!(matches!(bad_block, Err(StorageError::InvalidEvent(_))));
    let missing_provenance = storage.append_event(NewEvent::new(
        EventKind::MessageEnqueued,
        bot_id(1),
        Some(thread.id().clone()),
        base_message(
            json!({"kind": "user"}),
            json!([{"type": "text", "text": "hi"}]),
        ),
        ts(300),
    ));
    assert!(matches!(
        missing_provenance,
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);

    let missing_reply_checkpoint = storage.append_event(NewEvent::new(
        EventKind::StepCheckpointed,
        bot_id(1),
        Some(thread.id().clone()),
        json!({
            "turn_id": turn_id(1).to_string(),
            "reply_message_id": message_id(99).to_string(),
            "consumed_message_ids": [],
        }),
        ts(301),
    ));
    assert!(matches!(
        missing_reply_checkpoint,
        Err(StorageError::InvalidEvent(_))
    ));
    let duplicate_consumed_checkpoint = storage.append_event(NewEvent::new(
        EventKind::StepCheckpointed,
        bot_id(1),
        Some(thread.id().clone()),
        json!({
            "turn_id": turn_id(1).to_string(),
            "reply_message_id": message_id(1).to_string(),
            "consumed_message_ids": [
                message_id(1).to_string(),
                message_id(1).to_string()
            ],
        }),
        ts(302),
    ));
    match duplicate_consumed_checkpoint {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(detail.contains("duplicate"), "unexpected detail: {detail}");
        }
        other => panic!("expected duplicate checkpoint error, got {other:?}"),
    }
    assert_eq!(storage.last_seq().expect("last seq"), seq_before);
    assert!(
        storage
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );

    let input = user_message(1, thread.id(), "input", true, "d1", 303);
    storage.enqueue_message(&input).expect("enqueue");
    let reply = model_reply(2, thread.id(), "reply", 304);
    storage.append_message(&reply).expect("append reply");
    let seq_before_checkpoint = storage.last_seq().expect("last seq");
    let pending_consumed_checkpoint = storage.append_event(NewEvent::new(
        EventKind::StepCheckpointed,
        bot_id(1),
        Some(thread.id().clone()),
        json!({
            "turn_id": turn_id(1).to_string(),
            "reply_message_id": reply.id().to_string(),
            "consumed_message_ids": [input.id().to_string()],
        }),
        ts(305),
    ));
    assert!(matches!(
        pending_consumed_checkpoint,
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("last seq"), seq_before_checkpoint);
    assert_eq!(
        storage.inbox_pending(thread.id()).expect("pending").len(),
        1
    );
}

#[test]
fn event_log_is_append_only_across_connections() {
    let temp = TempDb::new("append-only");
    let storage = Storage::open(&temp.path).expect("open storage");
    storage
        .create_bot(&bot(1, Some("assistant"), 100))
        .expect("create bot");

    let raw = rusqlite::Connection::open(&temp.path).expect("raw open");
    raw.busy_timeout(std::time::Duration::from_secs(5))
        .expect("busy timeout");
    assert!(
        raw.execute(
            "INSERT OR REPLACE INTO event_log
             (seq, kind, bot_id, thread_id, payload, created_at)
             VALUES (?1, 'tampered', ?2, NULL, '{}', 0)",
            params![1_i64, bot_id(1).to_string()],
        )
        .is_err()
    );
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
            "INSERT INTO event_log
             (seq, kind, bot_id, thread_id, payload, created_at)
             VALUES (?1, 'tampered', ?2, NULL, '{}', 0)",
            params![1_i64, bot_id(1).to_string()],
        )
        .is_err()
    );
    drop(raw);

    let events = storage.read_events(&EventQuery::default()).expect("events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, EventKind::BotCreated);
    assert_eq!(
        storage.list_bots().expect("bots"),
        vec![bot(1, Some("assistant"), 100)]
    );
}

fn enqueue_concurrently(
    storage: &Storage,
    barrier: &Barrier,
    thread: &ThreadId,
    side: u16,
    rounds: u16,
) -> Vec<(u16, EnqueueOutcome)> {
    let mut outcomes = Vec::with_capacity(usize::from(rounds));
    for key in 0..rounds {
        barrier.wait();
        let message_id_num = 1_000 + key * 2 + side;
        let message = user_message(
            message_id_num,
            thread,
            &format!("side-{side}-key-{key}"),
            true,
            &format!("key-{key}"),
            500 + u64::from(key),
        );
        let outcome = storage
            .enqueue_message(&message)
            .expect("concurrent enqueue");
        outcomes.push((key, outcome));
    }
    outcomes
}

#[test]
fn concurrent_multi_instance_enqueue_serializes_seq_and_dedup() {
    let temp = TempDb::new("concurrent");
    let storage_a = Storage::open(&temp.path).expect("open storage a");
    setup_thread(&storage_a, 1, 1);
    let target_thread = thread(1, 1, Some("main"), 201);
    let storage_b = Storage::open(&temp.path).expect("open storage b");
    let rounds = 16_u16;

    let barrier = Barrier::new(2);
    let barrier_ref = &barrier;
    let thread_ref = target_thread.id();
    let storage_a_ref = &storage_a;
    let storage_b_ref = &storage_b;
    let results = std::thread::scope(|scope| {
        let first = scope
            .spawn(move || enqueue_concurrently(storage_a_ref, barrier_ref, thread_ref, 0, rounds));
        let second = scope
            .spawn(move || enqueue_concurrently(storage_b_ref, barrier_ref, thread_ref, 1, rounds));
        vec![
            first.join().expect("first thread"),
            second.join().expect("second thread"),
        ]
    });

    let mut per_key: BTreeMap<u16, Vec<EnqueueOutcome>> = BTreeMap::new();
    for (key, outcome) in results.into_iter().flatten() {
        per_key.entry(key).or_default().push(outcome);
    }
    assert_eq!(per_key.len(), usize::from(rounds));
    let mut accepted_seqs = Vec::new();
    for (key, outcomes) in per_key {
        assert_eq!(outcomes.len(), 2, "missing concurrent result for key {key}");
        let accepted: Vec<&EnqueueOutcome> = outcomes
            .iter()
            .filter(|outcome| !outcome.deduplicated)
            .collect();
        let deduplicated: Vec<&EnqueueOutcome> = outcomes
            .iter()
            .filter(|outcome| outcome.deduplicated)
            .collect();
        assert_eq!(accepted.len(), 1, "key {key} must be accepted once");
        assert_eq!(deduplicated.len(), 1, "key {key} must dedup once");
        assert!(accepted[0].event.is_some());
        assert!(deduplicated[0].event.is_none());
        assert_eq!(deduplicated[0].message, accepted[0].message);
        accepted_seqs.push(accepted[0].event.as_ref().expect("event").seq);
    }
    accepted_seqs.sort_unstable();
    let last_seq = storage_a.last_seq().expect("last seq");
    assert_eq!(last_seq, 2 + u64::from(rounds));
    assert_eq!(
        accepted_seqs,
        (3..=last_seq).collect::<Vec<_>>(),
        "accepted concurrent writes must receive contiguous global seq values"
    );
    assert_eq!(storage_b.last_seq().expect("last seq b"), last_seq);
    let events = storage_a
        .read_events(&EventQuery::default())
        .expect("events");
    assert_eq!(
        events.iter().map(|event| event.seq).collect::<Vec<_>>(),
        (1..=last_seq).collect::<Vec<_>>()
    );
    let pending = storage_a
        .inbox_pending(target_thread.id())
        .expect("pending inbox");
    assert_eq!(pending.len(), usize::from(rounds));
    let mut keys: Vec<&str> = pending
        .iter()
        .map(|entry| entry.message.dedup_key())
        .collect();
    keys.sort_unstable();
    let mut expected_keys: Vec<String> = (0..rounds).map(|key| format!("key-{key}")).collect();
    expected_keys.sort_unstable();
    assert_eq!(
        keys,
        expected_keys.iter().map(String::as_str).collect::<Vec<_>>()
    );
}

#[test]
fn model_requested_payload_carries_trigger_and_reply_ids_and_rebuilds() {
    // INV-PERSIST-1: model.requested commits its full payload before visibility.
    // INV-PERSIST-2: the derived model trace rebuilds these fields from the log.
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread_one = thread(1, 1, Some("main"), 201);
    let first = user_message(1, thread_one.id(), "first", false, "d1", 202);
    let trigger = user_message(2, thread_one.id(), "trigger", true, "d2", 203);
    storage.enqueue_message(&first).expect("enqueue first");
    storage.enqueue_message(&trigger).expect("enqueue trigger");
    let reply_id = message_id(9);
    let request = storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_one.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: trigger.id().clone(),
            reply_message_id: reply_id.clone(),
            message_ids: vec![first.id().clone(), trigger.id().clone()],
            created_at: ts(204),
        })
        .expect("record model request");
    assert_eq!(request.kind, EventKind::ModelRequested);
    assert_eq!(
        request.payload,
        json!({
            "turn_id": turn_id(1).to_string(),
            "trigger_message_id": trigger.id().to_string(),
            "reply_message_id": reply_id.to_string(),
            "message_ids": [first.id().to_string(), trigger.id().to_string()],
        })
    );

    let trace = storage.model_trace(thread_one.id()).expect("model trace");
    assert_eq!(trace.len(), 1);
    match &trace[0] {
        ModelTraceEntry::Request(entry) => {
            assert_eq!(entry.seq, request.seq);
            assert_eq!(entry.turn_id, turn_id(1));
            assert_eq!(entry.trigger_message_id, *trigger.id());
            assert_eq!(entry.reply_message_id, reply_id);
            assert_eq!(
                entry.message_ids,
                vec![first.id().clone(), trigger.id().clone()]
            );
        }
        other => panic!("expected request trace entry, got {other:?}"),
    }

    let before = storage.model_trace(thread_one.id()).expect("trace before");
    let report = storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        report.events_replayed,
        storage.last_seq().expect("last seq")
    );
    assert_eq!(
        storage.model_trace(thread_one.id()).expect("rebuilt trace"),
        before
    );
}

#[test]
fn invalid_model_requested_payloads_are_rejected_atomically() {
    // INV-PERSIST-1: rejected model.requested writes append no event and change no projection.
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread_one = thread(1, 1, Some("main"), 201);
    let thread_two = thread(2, 1, Some("other"), 202);
    storage
        .create_thread(&thread_two)
        .expect("create thread two");
    let input = user_message(1, thread_one.id(), "trigger", true, "d1", 203);
    let other_input = user_message(2, thread_two.id(), "other", true, "d2", 204);
    let second_input = user_message(3, thread_one.id(), "second", false, "d3", 205);
    storage.enqueue_message(&input).expect("enqueue input");
    storage
        .enqueue_message(&other_input)
        .expect("enqueue other");
    storage
        .enqueue_message(&second_input)
        .expect("enqueue second input");

    let valid = || {
        json!({
            "turn_id": turn_id(1).to_string(),
            "trigger_message_id": input.id().to_string(),
            "reply_message_id": message_id(9).to_string(),
            "message_ids": [input.id().to_string()],
        })
    };
    let seq_before = storage.last_seq().expect("last seq");

    for field in [
        "turn_id",
        "trigger_message_id",
        "reply_message_id",
        "message_ids",
    ] {
        let mut payload = valid();
        payload.as_object_mut().expect("object").remove(field);
        let result = storage.append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread_one.id().clone()),
            payload,
            ts(300),
        ));
        assert!(
            matches!(result, Err(StorageError::InvalidEvent(_))),
            "expected missing {field} rejection, got {result:?}"
        );
    }

    for (field, bad_value) in [
        ("turn_id", json!("turn_bad")),
        ("trigger_message_id", json!("msg_bad")),
        (
            "reply_message_id",
            json!("thr_0190a1b2-c3d4-7e5f-8a9b-000000000009"),
        ),
        ("message_ids", json!(["msg_bad"])),
        ("message_ids", json!("not-an-array")),
    ] {
        let mut payload = valid();
        payload[field] = bad_value;
        let result = storage.append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread_one.id().clone()),
            payload,
            ts(300),
        ));
        assert!(
            matches!(result, Err(StorageError::InvalidEvent(_))),
            "expected invalid {field} rejection, got {result:?}"
        );
    }

    let mut missing_trigger = valid();
    missing_trigger["trigger_message_id"] = json!(message_id(99).to_string());
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread_one.id().clone()),
            missing_trigger,
            ts(300),
        )),
        Err(StorageError::InvalidEvent(_))
    ));

    let mut other_thread_trigger = valid();
    other_thread_trigger["trigger_message_id"] = json!(other_input.id().to_string());
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread_one.id().clone()),
            other_thread_trigger,
            ts(300),
        )),
        Err(StorageError::InvalidEvent(_))
    ));

    let mut other_thread_context = valid();
    other_thread_context["message_ids"] =
        json!([input.id().to_string(), other_input.id().to_string()]);
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread_one.id().clone()),
            other_thread_context,
            ts(300),
        )),
        Err(StorageError::InvalidEvent(_))
    ));

    let mut empty_context = valid();
    empty_context["message_ids"] = json!([]);
    match storage.append_event(NewEvent::new(
        EventKind::ModelRequested,
        bot_id(1),
        Some(thread_one.id().clone()),
        empty_context,
        ts(300),
    )) {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(
                detail.contains("at least one"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected empty message_ids rejection, got {other:?}"),
    }

    let mut trigger_not_in_context = valid();
    trigger_not_in_context["message_ids"] = json!([second_input.id().to_string()]);
    match storage.append_event(NewEvent::new(
        EventKind::ModelRequested,
        bot_id(1),
        Some(thread_one.id().clone()),
        trigger_not_in_context,
        ts(300),
    )) {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(
                detail.contains("not included in message_ids"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected trigger membership rejection, got {other:?}"),
    }

    let missing_trigger_field = {
        let mut payload = valid();
        payload
            .as_object_mut()
            .expect("object")
            .remove("trigger_message_id");
        payload
    };
    match storage.append_event(NewEvent::new(
        EventKind::ModelRequested,
        bot_id(1),
        Some(thread_one.id().clone()),
        missing_trigger_field,
        ts(300),
    )) {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(
                detail.contains("incompatible old-version database"),
                "unexpected detail: {detail}"
            );
            assert!(
                detail.contains("new data directory"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected incompatible legacy payload rejection, got {other:?}"),
    }

    let missing_reply_field = {
        let mut payload = valid();
        payload
            .as_object_mut()
            .expect("object")
            .remove("reply_message_id");
        payload
    };
    match storage.append_event(NewEvent::new(
        EventKind::ModelRequested,
        bot_id(1),
        Some(thread_one.id().clone()),
        missing_reply_field,
        ts(300),
    )) {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(
                detail.contains("incompatible old-version database"),
                "unexpected detail: {detail}"
            );
            assert!(
                detail.contains("reply_message_id"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected incompatible legacy payload rejection, got {other:?}"),
    }

    let missing_thread = storage.append_event(NewEvent::new(
        EventKind::ModelRequested,
        bot_id(1),
        None,
        valid(),
        ts(300),
    ));
    assert!(matches!(missing_thread, Err(StorageError::InvalidEvent(_))));

    match storage.record_model_request(ModelRequestRecord {
        thread_id: thread_one.id().clone(),
        turn_id: turn_id(1),
        trigger_message_id: input.id().clone(),
        reply_message_id: message_id(9),
        message_ids: Vec::new(),
        created_at: ts(301),
    }) {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(
                detail.contains("at least one"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected empty message_ids rejection, got {other:?}"),
    }

    match storage.record_model_request(ModelRequestRecord {
        thread_id: thread_one.id().clone(),
        turn_id: turn_id(1),
        trigger_message_id: input.id().clone(),
        reply_message_id: message_id(9),
        message_ids: vec![second_input.id().clone()],
        created_at: ts(301),
    }) {
        Err(StorageError::InvalidEvent(detail)) => {
            assert!(
                detail.contains("not included in message_ids"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected trigger membership rejection, got {other:?}"),
    }

    assert!(matches!(
        storage.record_model_request(ModelRequestRecord {
            thread_id: thread_id(99),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: message_id(9),
            message_ids: vec![input.id().clone()],
            created_at: ts(301),
        }),
        Err(StorageError::NotFound {
            entity: "thread",
            ..
        })
    ));

    assert_eq!(storage.last_seq().expect("last seq"), seq_before);
    assert!(
        storage
            .model_trace(thread_one.id())
            .expect("trace")
            .is_empty()
    );

    // Unknown fields are ignored for additive evolution, matching existing payloads.
    let mut additive = valid();
    additive["future_field"] = json!({"nested": true});
    let event = storage
        .append_event(NewEvent::new(
            EventKind::ModelRequested,
            bot_id(1),
            Some(thread_one.id().clone()),
            additive.clone(),
            ts(302),
        ))
        .expect("unknown fields accepted");
    assert_eq!(event.kind, EventKind::ModelRequested);
    assert_eq!(event.seq, seq_before + 1);
    assert_eq!(event.payload, additive);
    let rebuilt = storage.rebuild_projections().expect("rebuild");
    assert_eq!(rebuilt.events_replayed, seq_before + 1);
    let trace = storage.model_trace(thread_one.id()).expect("trace");
    assert_eq!(trace.len(), 1);
    match &trace[0] {
        ModelTraceEntry::Request(entry) => {
            assert_eq!(entry.turn_id, turn_id(1));
            assert_eq!(entry.trigger_message_id, *input.id());
            assert_eq!(entry.reply_message_id, message_id(9));
            assert_eq!(entry.message_ids, vec![input.id().clone()]);
        }
        other => panic!("expected request trace entry, got {other:?}"),
    }
}

#[test]
fn schema_v2_database_upgrades_to_v3_and_accepts_new_model_requested_payload() {
    // INV-PERSIST-2: an upgraded v2 database rebuilds derived views from its log
    // and accepts new-schema model.requested events whose trace is rebuildable.
    let temp = TempDb::new("v2-upgrade-ok");
    let thread_one = thread(1, 1, Some("main"), 101);
    let input = user_message(1, thread_one.id(), "hello", true, "dedup-1", 102);
    {
        create_v2_database(&temp.path);
        let conn = rusqlite::Connection::open(&temp.path).expect("raw open v2");
        seed_v2_bot_thread_message(&conn, &input);
    }

    let storage = Storage::open(&temp.path).expect("upgrade v2 database");
    assert_eq!(
        storage.schema_version().expect("schema version"),
        CURRENT_SCHEMA_VERSION
    );
    assert_eq!(CURRENT_SCHEMA_VERSION, 3);
    let report = storage
        .rebuild_projections()
        .expect("rebuild upgraded v2 database");
    assert_eq!(report.events_replayed, 3);
    assert_eq!(
        storage.list_bots().expect("bots"),
        vec![bot(1, Some("assistant"), 100)]
    );
    assert_eq!(
        storage.list_threads(&bot_id(1)).expect("threads"),
        vec![thread(1, 1, Some("main"), 101)]
    );
    let pending = storage.inbox_pending(thread_one.id()).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].message, input);

    let request = storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_one.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: message_id(2),
            message_ids: vec![input.id().clone()],
            created_at: ts(103),
        })
        .expect("new-schema model.requested after upgrade");
    assert_eq!(request.seq, 4);
    assert_eq!(
        request.payload,
        json!({
            "turn_id": turn_id(1).to_string(),
            "trigger_message_id": input.id().to_string(),
            "reply_message_id": message_id(2).to_string(),
            "message_ids": [input.id().to_string()],
        })
    );

    let rebuilt = storage
        .rebuild_projections()
        .expect("rebuild after new model.requested");
    assert_eq!(rebuilt.events_replayed, 4);
    let trace = storage.model_trace(thread_one.id()).expect("trace");
    assert_eq!(trace.len(), 1);
    match &trace[0] {
        ModelTraceEntry::Request(entry) => {
            assert_eq!(entry.seq, 4);
            assert_eq!(entry.turn_id, turn_id(1));
            assert_eq!(entry.trigger_message_id, *input.id());
            assert_eq!(entry.reply_message_id, message_id(2));
            assert_eq!(entry.message_ids, vec![input.id().clone()]);
        }
        other => panic!("expected request trace entry, got {other:?}"),
    }
}

#[test]
fn schema_v2_database_with_legacy_model_requested_fails_rebuild_with_clear_error() {
    // INV-PERSIST-1: migration completes, but rebuilding from a legacy log that
    // lacks new model.requested fields must fail atomically with a clear error.
    let temp = TempDb::new("v2-upgrade-legacy-request");
    let thread_one = thread(1, 1, Some("main"), 101);
    let input = user_message(1, thread_one.id(), "hello", true, "dedup-1", 102);
    {
        create_v2_database(&temp.path);
        let conn = rusqlite::Connection::open(&temp.path).expect("raw open v2");
        seed_v2_bot_thread_message(&conn, &input);
        insert_v2_event(
            &conn,
            4,
            "model.requested",
            &bot_id(1),
            Some(thread_one.id()),
            &json!({
                "turn_id": turn_id(1).to_string(),
                "message_ids": [input.id().to_string()],
            }),
            103,
        );
    }

    let storage = Storage::open(&temp.path).expect("migration itself succeeds");
    assert_eq!(
        storage.schema_version().expect("schema version"),
        CURRENT_SCHEMA_VERSION
    );
    assert_eq!(
        storage.last_seq().expect("last seq"),
        4,
        "legacy event log remains readable after schema migration"
    );
    let error = storage
        .rebuild_projections()
        .expect_err("legacy model.requested must be rejected by rebuild");
    match error {
        StorageError::InvalidEvent(detail) => {
            assert!(
                detail.contains("incompatible old-version database"),
                "unexpected detail: {detail}"
            );
            assert!(
                detail.contains("trigger_message_id"),
                "unexpected detail: {detail}"
            );
            assert!(
                detail.contains("reply_message_id"),
                "unexpected detail: {detail}"
            );
            assert!(
                detail.contains("new data directory"),
                "unexpected detail: {detail}"
            );
        }
        other => panic!("expected incompatible legacy database error, got {other:?}"),
    }
    assert!(
        storage
            .rebuild_projections()
            .expect_err("replay rejection is deterministic")
            .to_string()
            .contains("new data directory")
    );
}

#[test]
fn model_failed_persists_audit_event_without_changing_projections_or_inbox() {
    // INV-PERSIST-1: model.failed must commit to the event log before it is visible.
    // INV-PERSIST-2: derived views stay rebuildable from a log containing model.failed.
    // INV-PERSIST-3: a failed turn leaves the trigger message pending across restart
    // (M1 scope: the unconsumed inbox message is not lost).
    let temp = TempDb::new("model-failed");
    let thread = thread(1, 1, Some("main"), 101);
    let input = user_message(1, thread.id(), "hello", true, "dedup-1", 102);
    let reply_id = message_id(9);

    let storage = Storage::open(&temp.path).expect("open storage");
    storage
        .create_bot(&bot(1, Some("assistant"), 100))
        .expect("create bot");
    storage.create_thread(&thread).expect("create thread");
    storage.enqueue_message(&input).expect("enqueue input");
    let request = storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: reply_id.clone(),
            message_ids: vec![input.id().clone()],
            created_at: ts(103),
        })
        .expect("record request");

    let before = snapshot(&storage, &bot_id(1), thread.id());
    assert_eq!(before.pending.len(), 1);
    assert!(before.history.is_empty());
    assert!(before.checkpoints.is_empty());
    assert_eq!(before.trace.len(), 1);

    let event = storage
        .record_model_failed(ModelFailedRecord {
            thread_id: thread.id().clone(),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: reply_id.clone(),
            error: ModelFailedError {
                agos_code: "failed".to_owned(),
                message: "upstream down".to_owned(),
                retryable: false,
            },
            created_at: ts(104),
        })
        .expect("record model failed");
    assert_eq!(event.seq, before.last_seq + 1);
    assert_eq!(event.kind, EventKind::ModelFailed);
    assert_eq!(event.kind.as_str(), "model.failed");
    assert_eq!(
        EventKind::parse("model.failed").expect("parse"),
        EventKind::ModelFailed
    );
    assert_eq!(event.bot_id, bot_id(1));
    assert_eq!(event.thread_id.as_ref(), Some(thread.id()));
    assert_eq!(event.created_at, ts(104));
    assert_eq!(
        event.payload,
        json!({
            "turn_id": turn_id(1).to_string(),
            "trigger_message_id": input.id().to_string(),
            "reply_message_id": reply_id.to_string(),
            "error": {
                "agos_code": "failed",
                "message": "upstream down",
                "retryable": false,
            }
        })
    );
    assert!(event.seq > request.seq);

    let after = snapshot(&storage, &bot_id(1), thread.id());
    assert_eq!(after.last_seq, before.last_seq + 1);
    assert_eq!(after.events.len(), before.events.len() + 1);
    assert_eq!(
        &after.events[..before.events.len()],
        before.events.as_slice()
    );
    assert_eq!(after.events.last(), Some(&event));
    assert_eq!(after.bots, before.bots);
    assert_eq!(after.threads, before.threads);
    assert_eq!(after.history, before.history);
    assert_eq!(after.inbox, before.inbox);
    assert_eq!(after.pending, before.pending);
    assert_eq!(after.trace, before.trace);
    assert_eq!(after.checkpoints, before.checkpoints);
    assert!(after.history.is_empty());
    assert!(after.checkpoints.is_empty());
    assert_eq!(after.pending.len(), 1);
    assert!(!after.pending[0].consumed);
    assert_eq!(after.pending[0].message, input);
    assert_eq!(after.trace.len(), 1);
    drop(storage);

    let reopened = Storage::open(&temp.path).expect("reopen storage");
    assert_eq!(
        reopened
            .read_events(&EventQuery::default())
            .expect("events"),
        after.events
    );
    assert_eq!(reopened.last_seq().expect("last seq"), after.last_seq);
    assert_eq!(
        reopened.inbox_pending(thread.id()).expect("pending"),
        after.pending
    );
    assert!(
        reopened
            .thread_history(thread.id())
            .expect("history")
            .is_empty()
    );
    assert!(
        reopened
            .checkpoints(thread.id())
            .expect("checkpoints")
            .is_empty()
    );
    assert_eq!(
        reopened.model_trace(thread.id()).expect("trace"),
        after.trace
    );

    let report = reopened
        .rebuild_projections()
        .expect("rebuild with model.failed");
    assert_eq!(report.events_replayed, after.last_seq);
    let rebuilt = snapshot(&reopened, &bot_id(1), thread.id());
    assert_eq!(rebuilt, after);
}

#[test]
fn invalid_model_failed_payloads_are_rejected_atomically() {
    // INV-PERSIST-1: rejected model.failed writes append no event and change no view.
    let storage = Storage::open_in_memory().expect("open storage");
    setup_thread(&storage, 1, 1);
    let thread_one = thread(1, 1, Some("main"), 201);
    let thread_two = thread(2, 1, Some("other"), 202);
    storage
        .create_thread(&thread_two)
        .expect("create thread two");
    let input = user_message(1, thread_one.id(), "trigger", true, "d1", 203);
    let other_input = user_message(2, thread_two.id(), "other", true, "d2", 204);
    storage.enqueue_message(&input).expect("enqueue input");
    storage
        .enqueue_message(&other_input)
        .expect("enqueue other");

    let valid = || {
        json!({
            "turn_id": turn_id(1).to_string(),
            "trigger_message_id": input.id().to_string(),
            "reply_message_id": message_id(9).to_string(),
            "error": {
                "agos_code": "failed",
                "message": "upstream down",
                "retryable": false,
            }
        })
    };
    let seq_before = storage.last_seq().expect("last seq");

    let mut missing_fields = Vec::new();
    for field in ["turn_id", "trigger_message_id", "reply_message_id", "error"] {
        let mut payload = valid();
        payload.as_object_mut().expect("object").remove(field);
        missing_fields.push(payload);
    }
    for field in ["agos_code", "message", "retryable"] {
        let mut payload = valid();
        payload["error"]
            .as_object_mut()
            .expect("error object")
            .remove(field);
        missing_fields.push(payload);
    }
    for payload in missing_fields {
        let result = storage.append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            payload,
            ts(300),
        ));
        assert!(
            matches!(result, Err(StorageError::InvalidEvent(_))),
            "expected missing field rejection, got {result:?}"
        );
    }

    for (field, bad_value) in [
        ("turn_id", json!("turn_bad")),
        ("trigger_message_id", json!("msg_bad")),
        (
            "reply_message_id",
            json!("thr_0190a1b2-c3d4-7e5f-8a9b-000000000009"),
        ),
    ] {
        let mut payload = valid();
        payload[field] = bad_value;
        let result = storage.append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            payload,
            ts(300),
        ));
        assert!(
            matches!(result, Err(StorageError::InvalidEvent(_))),
            "expected invalid {field} rejection, got {result:?}"
        );
    }

    for (field, bad_value) in [
        ("agos_code", json!(123)),
        ("message", json!(["not", "a", "string"])),
        ("retryable", json!("false")),
        ("retryable", json!(null)),
    ] {
        let mut payload = valid();
        payload["error"][field] = bad_value;
        let result = storage.append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            payload,
            ts(300),
        ));
        assert!(
            matches!(result, Err(StorageError::InvalidEvent(_))),
            "expected invalid error.{field} rejection, got {result:?}"
        );
    }

    let mut non_object_error = valid();
    non_object_error["error"] = json!("boom");
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            non_object_error,
            ts(300),
        )),
        Err(StorageError::InvalidEvent(_))
    ));

    let missing_thread = storage.append_event(NewEvent::new(
        EventKind::ModelFailed,
        bot_id(1),
        None,
        valid(),
        ts(300),
    ));
    assert!(matches!(missing_thread, Err(StorageError::InvalidEvent(_))));

    let missing_trigger = {
        let mut payload = valid();
        payload["trigger_message_id"] = json!(message_id(99).to_string());
        payload
    };
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            missing_trigger,
            ts(300),
        )),
        Err(StorageError::InvalidEvent(_))
    ));

    let other_thread_trigger = {
        let mut payload = valid();
        payload["trigger_message_id"] = json!(other_input.id().to_string());
        payload
    };
    assert!(matches!(
        storage.append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            other_thread_trigger,
            ts(300),
        )),
        Err(StorageError::InvalidEvent(_))
    ));

    assert!(matches!(
        storage.record_model_failed(ModelFailedRecord {
            thread_id: thread_id(99),
            turn_id: turn_id(1),
            trigger_message_id: input.id().clone(),
            reply_message_id: message_id(9),
            error: ModelFailedError {
                agos_code: "failed".to_owned(),
                message: "upstream down".to_owned(),
                retryable: false,
            },
            created_at: ts(301),
        }),
        Err(StorageError::NotFound {
            entity: "thread",
            ..
        })
    ));

    assert_eq!(storage.last_seq().expect("last seq"), seq_before);
    assert_eq!(
        storage
            .read_events(&EventQuery::default())
            .expect("events")
            .len(),
        5
    );
    assert_eq!(
        storage.inbox_pending(thread_one.id()).expect("pending"),
        vec![InboxEntry {
            enqueue_seq: 4,
            bot_id: bot_id(1),
            message: input.clone(),
            consumed: false,
            consumed_seq: None,
        }]
    );

    // Unknown fields are ignored for additive evolution, matching existing payloads.
    let mut additive = valid();
    additive["future_field"] = json!({"nested": true});
    additive["error"]["future_detail"] = json!("kept");
    let event = storage
        .append_event(NewEvent::new(
            EventKind::ModelFailed,
            bot_id(1),
            Some(thread_one.id().clone()),
            additive.clone(),
            ts(302),
        ))
        .expect("unknown fields accepted");
    assert_eq!(event.kind, EventKind::ModelFailed);
    assert_eq!(event.seq, seq_before + 1);
    assert_eq!(event.payload, additive);
    let stored = storage
        .get_event(event.seq)
        .expect("get event")
        .expect("stored event");
    assert_eq!(stored, event);
    assert!(
        storage
            .inbox_pending(thread_one.id())
            .expect("pending")
            .len()
            == 1
    );

    let rebuilt = storage.rebuild_projections().expect("rebuild");
    assert_eq!(rebuilt.events_replayed, seq_before + 1);
    assert!(
        storage
            .thread_history(thread_one.id())
            .expect("history")
            .is_empty()
    );
    assert!(
        storage
            .checkpoints(thread_one.id())
            .expect("checkpoints")
            .is_empty()
    );
    assert!(
        storage
            .model_trace(thread_one.id())
            .expect("trace")
            .is_empty()
    );
}
