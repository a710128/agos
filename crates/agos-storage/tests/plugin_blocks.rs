//! Storage tests for the generic Plugin block envelope (INV-PERS-11 / INV-PLG-8).

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;

fn plugin_payload(body: &str) -> PluginBlockPayload {
    let data = JsonValue::Object(
        [
            ("b".to_owned(), JsonValue::Integer(2)),
            (
                "a".to_owned(),
                JsonValue::Array(vec![JsonValue::String("x".to_owned())]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    PluginBlockPayload::new("ghost", "ghost.notice", body, Some(data)).unwrap()
}

fn plugin_block(body: &str) -> SpecialBlock {
    SpecialBlock::new(
        SpecialPayload::Plugin(plugin_payload(body)),
        Provenance::Plugin {
            plugin_id: "ghost".to_owned(),
        },
    )
    .unwrap()
}

fn plugin_message(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    thread_id: &ThreadId,
    body: &str,
    dedup: &str,
) -> Message {
    Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        MessageSource::Plugin {
            plugin_id: "ghost".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(plugin_block(body))],
        false,
        dedup,
        None,
        clock.next(),
    )
}

#[test]
fn inv_pers_11_inv_plg_8_plugin_block_roundtrip_projection_paging_rebuild_fork_and_inbox() {
    // INV-PERS-11 / INV-PERS-4 / INV-PLG-8: strict Plugin codec persists/projections,
    // pages, rebuilds, and shares byte-identical prefix on fork without registry.
    let storage = open_manual_memory(32);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let message = plugin_message(&ids, &mut clock, &thread_id, "plugin body", "plugin-1");
    let message_id = message.id.clone();
    let head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        vec![EventPayload::MessageAppended(message.clone())],
    );
    assert_eq!(storage.schema_version().unwrap(), 5);
    let history = storage.thread_history(&thread_id).unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, message.content);
    let page = storage
        .thread_history_page(&thread_id, &HistoryQuery::default())
        .unwrap();
    assert_eq!(page.messages, history);
    assert_eq!(page.text, "");
    assert_eq!(page.total_chars, 0);
    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert!(snapshot.messages.iter().any(|m| m.id == message_id));
    let restore = storage.thread_restore_input(&thread_id).unwrap();
    assert!(restore.head_segment_id.is_some());
    assert_eq!(restore.thread_id, thread_id);

    // Inbox delivery of a Plugin block is also validated and persisted.
    let inbox_id = ids.next_message_id();
    let inbox_payloads = inbox_payloads(
        &inbox_id,
        &thread_id,
        ItemType::Synthetic,
        Delivery::Steer,
        false,
        MessageSource::Plugin {
            plugin_id: "ghost".to_owned(),
        },
        vec![ContentBlock::special(plugin_block("inbox body"))],
        None,
        &mut clock,
    );
    let mut head = head;
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        inbox_payloads,
    );
    let page = storage
        .thread_history_page(&thread_id, &HistoryQuery::default())
        .unwrap();
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.messages[1].id, inbox_id);

    // Rebuild reproduces projections and graph validates.
    let report = storage.rebuild_projections().unwrap();
    assert!(report.events_replayed >= 3);
    let rebuilt = storage.thread_history(&thread_id).unwrap();
    assert_eq!(rebuilt, page.messages);
    storage.load_history_graph().unwrap();

    // Fork shares the plugin message content byte-identically.
    let (fork_id, _fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        Some(head.clone()),
    );
    let fork_history = storage.thread_history(&fork_id).unwrap();
    assert_eq!(
        fork_history[..2]
            .iter()
            .map(|message| (message.source.clone(), message.content.clone()))
            .collect::<Vec<_>>(),
        rebuilt
            .iter()
            .map(|message| (message.source.clone(), message.content.clone()))
            .collect::<Vec<_>>()
    );
    storage.load_history_graph().unwrap();
}

#[test]
fn inv_pers_11_inv_plg_8_invalid_plugin_block_append_rolls_back_and_corrupt_fails_closed() {
    // INV-PERS-11 / INV-PERS-6: invalid Plugin special blocks are rejected on
    // append; corrupt persisted Plugin blocks fail graph and rebuild closed.
    let storage = open_manual_memory(16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let before = storage.counts().unwrap();
    let mut bad = plugin_message(&ids, &mut clock, &thread_id, "bad body", "bad-1");
    if let [ContentBlock::Special(block)] = bad.content.as_mut_slice() {
        block.marker = "<agos_plugin_wrong.marker.v1>".to_owned();
    }
    let batch = thread_batch(
        &bot_id,
        &thread_id,
        ids.next_segment_id(),
        Some(head),
        vec![EventPayload::MessageAppended(bad)],
        &mut clock,
    );
    assert_eq!(
        storage.enqueue_thread(batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert_eq!(storage.counts().unwrap(), before);
    assert!(
        storage
            .thread_recovery_snapshot(&thread_id)
            .unwrap()
            .messages
            .is_empty()
    );

    // Corrupt persisted event payload on disk and ensure graph+rebuild fail closed.
    let dir = TempDir::new();
    let path = dir.db_path();
    {
        let mut storage = open_manual(&path, 16);
        let mut clock = Clock::new();
        let bot_id = setup_bot(&storage, &ids, &mut clock);
        let thread_id = ids.next_thread_id();
        let message = plugin_message(&ids, &mut clock, &thread_id, "persisted body", "p-1");
        create_thread(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &thread_id,
            vec![EventPayload::MessageAppended(message)],
        );
        storage.shutdown().unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "DROP TRIGGER IF EXISTS event_log_no_update;
             DROP TRIGGER IF EXISTS event_log_no_delete;",
        )
        .unwrap();
        let payload: String = conn
            .query_row(
                "SELECT payload FROM event_log WHERE kind = 'message.appended' LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let corrupted = payload.replace(
            "<agos_plugin_ghost.ghost.notice.v1>",
            "<agos_plugin_wrong.marker.v1>",
        );
        assert_ne!(payload, corrupted);
        conn.execute(
            "UPDATE event_log SET payload = ?1 WHERE kind = 'message.appended'",
            rusqlite::params![corrupted],
        )
        .unwrap();
    }
    let reopened = open_manual(&path, 16);
    let graph_error = reopened.load_history_graph().expect_err("corrupt graph");
    assert!(matches!(graph_error, StorageError::CorruptHistory { .. }));
    let rebuild_error = reopened.rebuild_projections().expect_err("corrupt rebuild");
    assert!(matches!(
        rebuild_error,
        StorageError::CorruptHistory { .. } | StorageError::InvalidEvent(_)
    ));
}

#[test]
fn inv_plg_6_inv_pers_1_inv_pers_11_plugin_block_ledger_state_atomic_fault_rollback() {
    // INV-PLG-6 / INV-PERS-1 / INV-PERS-11: Plugin block message + hook ledger
    // + core state in one durable batch roll back atomically on write failure;
    // rebuild after reopen sees none of the partial batch.
    let dir = TempDir::new();
    let path = dir.db_path();
    let mut storage = open_manual(&path, 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let message = plugin_message(&ids, &mut clock, &thread_id, "atomic body", "atomic-1");
    let message_id = message.id.clone();
    let record = CoreHookExecution::new(
        CoreHookScope::Thread,
        CoreHookOwner::Plugin {
            plugin_id: "ghost".to_owned(),
        },
        CoreHookStage::ThreadInit,
        0,
        CoreHookOutcome::Appended,
        vec![message_id.clone()],
    )
    .unwrap();
    let state = ThreadCoreStateUpdatedPayload::new(CoreThreadState {
        permissions: Some(CorePermissionsState {
            allowed: vec!["read".to_owned()],
            forbidden: vec![],
            applied: true,
        }),
        ..CoreThreadState::default()
    })
    .unwrap();
    let batch = thread_batch(
        &bot_id,
        &thread_id,
        ids.next_segment_id(),
        Some(head),
        vec![
            EventPayload::MessageAppended(message),
            EventPayload::ThreadHookExecuted(record),
            EventPayload::ThreadCoreStateUpdated(state),
        ],
        &mut clock,
    );
    let before = storage.counts().unwrap();
    storage.inject_write_failure();
    assert_eq!(
        storage.enqueue_thread(batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert_eq!(storage.counts().unwrap(), before);
    let thread = storage.get_thread(&thread_id).unwrap().unwrap();
    assert!(thread.core_ledger.is_empty());
    assert!(thread.core_state.permissions.is_none());
    storage.shutdown().unwrap();
    let reopened = open_manual(&path, 16);
    reopened.load_history_graph().unwrap();
    reopened.rebuild_projections().unwrap();
    let history = reopened.thread_history(&thread_id).unwrap();
    assert!(!history.iter().any(|m| m.id == message_id));
    let record = reopened.get_thread(&thread_id).unwrap().unwrap();
    assert!(record.core_ledger.is_empty());
    assert!(record.core_state.permissions.is_none());
    // No partial block/ledger/state writes and thread remains usable.
    let mut head = record.head_segment_id.unwrap();
    let mut clock2 = clock;
    let next = plugin_message(&ids, &mut clock2, &thread_id, "ok body", "atomic-2");
    append_thread_payloads(
        &reopened,
        &ids,
        &mut clock2,
        &bot_id,
        &thread_id,
        &mut head,
        vec![EventPayload::MessageAppended(next.clone())],
    );
    assert!(
        reopened
            .thread_history(&thread_id)
            .unwrap()
            .iter()
            .any(|m| m.id == next.id)
    );
}

#[test]
fn inv_plg_6_inv_pers_1_inv_pers_12_merged_terminal_close_observation_batch_atomic() {
    // INV-PLG-6 / INV-PERS-1 / INV-PERS-12: terminal event + TurnSettled and
    // ThreadClosed observation ledger in one durable batch are atomic; a write
    // failure rolls back the whole batch, and a successful retry persists all.
    let dir = TempDir::new();
    let path = dir.db_path();
    let mut storage = open_manual(&path, 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let (trigger, payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "root", true);
    append_thread_payloads(
        &storage, &ids, &mut clock, &bot_id, &thread_id, &mut head, payloads,
    );
    let settled = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: trigger,
        },
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::TurnSettled,
        0,
        CoreHookOutcome::Observed,
        vec![],
    )
    .unwrap();
    let closed = CoreHookExecution::new(
        CoreHookScope::Thread,
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::ThreadClosed,
        0,
        CoreHookOutcome::Observed,
        vec![],
    )
    .unwrap();
    let make_batch = |clock: &mut Clock, head: &SegmentId| {
        thread_batch(
            &bot_id,
            &thread_id,
            ids.next_segment_id(),
            Some(head.clone()),
            vec![
                EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                    reason: Some("bye".to_owned()),
                    cancelled_open_turns: vec![],
                }),
                EventPayload::ThreadHookExecuted(settled.clone()),
                EventPayload::ThreadHookExecuted(closed.clone()),
            ],
            clock,
        )
    };
    let before = storage.counts().unwrap();
    let failed_batch = make_batch(&mut clock, &head);
    storage.inject_write_failure();
    assert_eq!(
        storage.enqueue_thread(failed_batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert_eq!(storage.counts().unwrap(), before);
    let record = storage.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(record.status, ThreadStatus::Active);
    assert!(record.core_ledger.is_empty());
    storage.shutdown().unwrap();
    let reopened = open_manual(&path, 16);
    reopened.load_history_graph().unwrap();
    let record = reopened.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(record.status, ThreadStatus::Active);
    assert!(record.core_ledger.is_empty());

    // Retry the same merged batch without the fault: terminal + both ledger
    // records persist together and graph validation still accepts them.
    let retry_batch = make_batch(&mut clock, &head);
    assert_eq!(
        reopened.enqueue_thread(retry_batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = reopened.writer_step().unwrap();
    assert!(
        matches!(step.outcome, WriteOutcome::Persisted),
        "unexpected: {:?}",
        step.outcome
    );
    let record = reopened.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(record.status, ThreadStatus::Terminated);
    assert!(record.core_ledger.contains(&settled));
    assert!(record.core_ledger.contains(&closed));
    reopened.load_history_graph().unwrap();
    reopened.rebuild_projections().unwrap();
    let record = reopened.get_thread(&thread_id).unwrap().unwrap();
    assert!(record.core_ledger.contains(&settled));
    assert!(record.core_ledger.contains(&closed));
    let _ = &mut head;
}
