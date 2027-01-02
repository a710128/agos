//! Storage tests for special block codec/schema and generic hook state.

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;

fn memory_context_block(body: &str) -> SpecialBlock {
    SpecialBlock::new(
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: body.to_owned(),
        }),
        Provenance::Memory,
    )
    .expect("valid memory context")
}

fn special_memory_message(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    thread_id: &ThreadId,
    body: &str,
    dedup: &str,
) -> Message {
    let ts = clock.next();
    Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        MessageSource::Memory,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(memory_context_block(body))],
        false,
        dedup,
        None,
        ts,
    )
}

#[test]
fn inv_pers_11_special_block_roundtrip_rebuild_and_fail_closed_validation() {
    // INV-PERS-11: strict special codec/schema 3, structured history preservation,
    // rebuild support, and fail-closed validation of persisted special blocks.
    let storage = open_manual_memory(16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    assert_eq!(storage.schema_version().unwrap(), 3);
    assert_eq!(storage.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);

    let special = special_memory_message(
        &ids,
        &mut clock,
        &thread_id,
        "<memory_rules>r</memory_rules>",
        "memory-special",
    );
    let special_id = special.id.clone();
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        vec![EventPayload::MessageAppended(special.clone())],
    );
    let page = storage
        .thread_history_page(&thread_id, &HistoryQuery::default())
        .expect("history page");
    assert!(
        page.messages
            .iter()
            .any(|message| message.id == special_id && message.content == special.content)
    );
    assert_eq!(page.text, "");
    assert_eq!(page.total_chars, 0);

    let report = storage.rebuild_projections().expect("rebuild");
    assert!(report.events_replayed >= 3);
    let page_after = storage
        .thread_history_page(&thread_id, &HistoryQuery::default())
        .expect("history after rebuild");
    assert_eq!(page_after.messages, page.messages);
    storage.load_history_graph().expect("graph valid");
}

#[test]
fn inv_pers_11_storage_rejects_invalid_special_append_and_corrupt_persisted_special() {
    // INV-PERS-11: invalid special append rolls back whole batch; corrupt persisted
    // special message fails closed during graph validation.
    let storage = open_manual_memory(16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let before = storage.counts().unwrap();

    let ts = clock.next();
    let mut invalid = Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        MessageSource::Memory,
        Some(ItemType::Synthetic),
        vec![
            ContentBlock::text("mixed", Provenance::Memory),
            ContentBlock::Special(memory_context_block("<memory_rules>r</memory_rules>")),
        ],
        false,
        "invalid-special",
        None,
        ts,
    );
    invalid.thread_id = thread_id.clone();
    let batch = thread_batch(
        &bot_id,
        &thread_id,
        ids.next_segment_id(),
        Some(head.clone()),
        vec![EventPayload::MessageAppended(invalid)],
        &mut clock,
    );
    assert_eq!(
        storage.enqueue_thread(batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    let after = storage.counts().unwrap();
    assert_eq!(after, before);
    assert!(
        storage
            .thread_recovery_snapshot(&thread_id)
            .unwrap()
            .messages
            .is_empty()
    );

    // Persist a valid special block through the API, corrupt its stored JSON on disk,
    // and verify load_history_graph fails closed.
    let dir = TempDir::new();
    let path = dir.db_path();
    {
        let mut storage = open_manual(&path, 16);
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let mut clock = Clock::new();
        let bot_id = setup_bot(&storage, &ids, &mut clock);
        let thread_id = ids.next_thread_id();
        let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
        let special = special_memory_message(
            &ids,
            &mut clock,
            &thread_id,
            "<memory_rules>r</memory_rules>",
            "memory-special",
        );
        append_thread_payloads(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &thread_id,
            &mut head,
            vec![EventPayload::MessageAppended(special)],
        );
        storage.shutdown().unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let message: String = conn
            .query_row("SELECT message_json FROM messages LIMIT 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        let corrupted = message.replacen("\"MemoryContext\"", "\"UnknownKind\"", 1);
        assert_ne!(corrupted, message);
        conn.execute(
            "UPDATE messages SET message_json = ?1",
            rusqlite::params![corrupted],
        )
        .unwrap();
    }
    let reopened = open_manual(&path, 16);
    let error = reopened
        .load_history_graph()
        .expect_err("corrupt special rejected");
    assert!(
        error.to_string().contains("corrupt")
            || error.to_string().contains("invalid")
            || error.to_string().contains("UnknownKind"),
        "unexpected error: {error}"
    );
}

#[test]
fn inv_pers_12_hook_state_atomic_batch_projection_rebuild_and_fork_inheritance() {
    // INV-PERS-12: hook-state value and special block persistence are atomic;
    // projection, rebuild, restore snapshot, and Thread-scope fork inheritance.
    let storage = open_manual_memory(32);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let special = special_memory_message(
        &ids,
        &mut clock,
        &thread_id,
        "<memory_rules>r</memory_rules>",
        "memory-special",
    );
    let special_id = special.id.clone();
    let (root_trigger, root_events) =
        user_message_payloads(&ids, &mut clock, &thread_id, "root trigger", true);
    let (msg_id, msg_events) =
        user_message_payloads(&ids, &mut clock, &thread_id, "second message", false);
    let thread_state = |value: i64| {
        EventPayload::ThreadHookStateUpdated(
            ThreadHookStateUpdatedPayload::new(
                HookStateScope::Thread,
                "memory.last_memory_revision",
                JsonValue::Integer(value),
            )
            .unwrap(),
        )
    };
    let mut initial_payloads = vec![EventPayload::MessageAppended(special)];
    initial_payloads.extend(root_events);
    initial_payloads.extend(msg_events);
    initial_payloads.push(thread_state(3));
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        initial_payloads,
    );
    let record = storage.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(
        record
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(3))
    );
    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(
        snapshot
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(3))
    );
    let restore = storage.thread_restore_input(&thread_id).unwrap();
    assert_eq!(
        restore
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(3))
    );
    // RootTurn/Message scopes persist too but are not copied by fork init.
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        vec![
            EventPayload::ThreadHookStateUpdated(
                ThreadHookStateUpdatedPayload::new(
                    HookStateScope::RootTurn {
                        trigger_message_id: root_trigger.clone(),
                    },
                    "memory.context",
                    JsonValue::String("appended".to_owned()),
                )
                .unwrap(),
            ),
            EventPayload::ThreadHookStateUpdated(
                ThreadHookStateUpdatedPayload::new(
                    HookStateScope::Message {
                        message_id: msg_id.clone(),
                    },
                    "thread.error_context",
                    JsonValue::String("attached".to_owned()),
                )
                .unwrap(),
            ),
        ],
    );
    storage.rebuild_projections().unwrap();
    let rebuilt = storage.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(
        rebuilt
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(3))
    );
    assert_eq!(
        rebuilt
            .hook_state
            .root_value(&root_trigger, "memory.context"),
        Some(&JsonValue::String("appended".to_owned()))
    );
    assert_eq!(
        rebuilt
            .hook_state
            .message_value(&msg_id, "thread.error_context"),
        Some(&JsonValue::String("attached".to_owned()))
    );
    let page = storage
        .thread_history_page(&thread_id, &HistoryQuery::default())
        .unwrap();
    assert!(page.messages.iter().any(|message| message.id == special_id));
    storage.load_history_graph().unwrap();

    // Hook-state update advances without changing stored messages.
    let before_update = storage.counts().unwrap();
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        vec![thread_state(5)],
    );
    assert_eq!(
        storage
            .get_thread(&thread_id)
            .unwrap()
            .unwrap()
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(5))
    );
    assert_eq!(storage.counts().unwrap().messages, before_update.messages);

    // Invalid payload in a thread-state batch rolls back the earlier valid update.
    let counts_before_failure = storage.counts().unwrap();
    let invalid_state = ThreadHookStateUpdatedPayload {
        scope: HookStateScope::Thread,
        key: String::new(),
        value: JsonValue::Integer(9),
    };
    let batch = thread_batch(
        &bot_id,
        &thread_id,
        ids.next_segment_id(),
        Some(head.clone()),
        vec![
            thread_state(7),
            EventPayload::ThreadHookStateUpdated(invalid_state),
        ],
        &mut clock,
    );
    assert_eq!(
        storage.enqueue_thread(batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert_eq!(storage.counts().unwrap(), counts_before_failure);
    assert_eq!(
        storage
            .get_thread(&thread_id)
            .unwrap()
            .unwrap()
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(5))
    );

    // Fork init inherits captured Thread-scope state; RootTurn/Message scopes do not copy.
    let prefix_msg_id = msg_id.clone();
    let (fork_thread_id, _, batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        Some(head.clone()),
        false,
        |_, _, _| {
            vec![
                thread_state(5),
                EventPayload::ThreadHookStateUpdated(
                    ThreadHookStateUpdatedPayload::new(
                        HookStateScope::Message {
                            message_id: prefix_msg_id.clone(),
                        },
                        "fork.seen",
                        JsonValue::String("shared-prefix".to_owned()),
                    )
                    .unwrap(),
                ),
            ]
        },
    );
    enqueue_and_flush(&storage, batch);
    let fork_snapshot = storage.thread_recovery_snapshot(&fork_thread_id).unwrap();
    assert_eq!(
        fork_snapshot
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(5))
    );
    assert_eq!(
        fork_snapshot
            .hook_state
            .root_value(&root_trigger, "memory.context"),
        None
    );
    assert_eq!(
        fork_snapshot
            .hook_state
            .message_value(&msg_id, "thread.error_context"),
        None
    );
    assert_eq!(
        fork_snapshot.hook_state.message_value(&msg_id, "fork.seen"),
        Some(&JsonValue::String("shared-prefix".to_owned())),
        "explicit fork state may target a shared-prefix message"
    );
    let fork_restore = storage.thread_restore_input(&fork_thread_id).unwrap();
    assert_eq!(
        fork_restore
            .hook_state
            .thread_value("memory.last_memory_revision"),
        Some(&JsonValue::Integer(5))
    );
    storage.load_history_graph().unwrap();
}
