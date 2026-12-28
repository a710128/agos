//! Integration tests for SQLite event log, persistence, inbox, and checkpoints.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use agos_domain::{
    Bot, BotId, ContentBlock, FinishReason, Message, MessageId, MessageSource, Provenance, Thread,
    ThreadId, Timestamp, TurnId,
};
use agos_storage::{
    CURRENT_SCHEMA_VERSION, EnqueueOutcome, EventEnvelope, EventKind, EventQuery, InboxEntry,
    ModelRequestRecord, ModelTraceEntry, NewEvent, RebuildReport, StepCheckpoint, StepCommit,
    Storage, StorageError,
};
use serde_json::json;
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
