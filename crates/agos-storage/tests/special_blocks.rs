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
    assert_eq!(storage.schema_version().unwrap(), 5);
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
fn inv_plg_6_core_ledger_and_state_atomic_projection_rebuild_and_fork_inheritance() {
    // INV-PLG-6 / INV-PERS-12 / INV-PERS-1: core ledger and core state records
    // are atomic with canonical blocks, rebuild from event_log, restore, and
    // inherit Thread-scope ledger/core state on fork without copying RootTurn/Message scopes.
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
    let (_msg_id, msg_events) =
        user_message_payloads(&ids, &mut clock, &thread_id, "second message", false);
    let thread_init_record = CoreHookExecution::new(
        CoreHookScope::Thread,
        CoreHookOwner::Plugin {
            plugin_id: "memory".to_owned(),
        },
        CoreHookStage::ThreadInit,
        0,
        CoreHookOutcome::Empty,
        vec![],
    )
    .unwrap();
    let state = |allowed: &str| {
        EventPayload::ThreadCoreStateUpdated(
            ThreadCoreStateUpdatedPayload::new(CoreThreadState {
                permissions: Some(CorePermissionsState {
                    allowed: vec![allowed.to_owned()],
                    forbidden: vec![],
                    applied: true,
                }),
                ..CoreThreadState::default()
            })
            .unwrap(),
        )
    };
    let mut initial_payloads = vec![EventPayload::MessageAppended(special)];
    initial_payloads.extend(root_events);
    initial_payloads.extend(msg_events);
    initial_payloads.push(EventPayload::ThreadHookExecuted(thread_init_record.clone()));
    initial_payloads.push(state("read"));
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
    assert_eq!(record.core_ledger, vec![thread_init_record.clone()]);
    assert_eq!(
        record
            .core_state
            .permissions
            .as_ref()
            .map(|permissions| permissions.allowed.clone()),
        Some(vec!["read".to_owned()])
    );
    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(snapshot.core_ledger, record.core_ledger);
    assert_eq!(snapshot.core_state, record.core_state);
    let restore = storage.thread_restore_input(&thread_id).unwrap();
    assert_eq!(restore.core_ledger, record.core_ledger);
    assert_eq!(restore.core_state, record.core_state);

    // RootTurn/Message scopes persist too.
    let first_model = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: root_trigger.clone(),
        },
        CoreHookOwner::Plugin {
            plugin_id: "memory".to_owned(),
        },
        CoreHookStage::FirstModelRequest,
        0,
        CoreHookOutcome::Appended,
        vec![special_id.clone()],
    )
    .unwrap();
    let delivered_id = ids.next_message_id();
    let delivery_payloads = inbox_payloads(
        &delivered_id,
        &thread_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("delivered message", Provenance::User),
        None,
        &mut clock,
    );
    let delivered = CoreHookExecution::new(
        CoreHookScope::Message {
            message_id: delivered_id.clone(),
        },
        CoreHookOwner::Plugin {
            plugin_id: "memory".to_owned(),
        },
        CoreHookStage::InboxDelivered,
        0,
        CoreHookOutcome::Observed,
        vec![],
    )
    .unwrap();
    let mut ledger_payloads = vec![EventPayload::ThreadHookExecuted(first_model.clone())];
    ledger_payloads.extend(delivery_payloads);
    ledger_payloads.push(EventPayload::ThreadHookExecuted(delivered.clone()));
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        ledger_payloads,
    );
    storage.rebuild_projections().unwrap();
    let rebuilt = storage.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(rebuilt.core_ledger.len(), 3);
    assert!(rebuilt.core_ledger.contains(&thread_init_record));
    assert!(rebuilt.core_ledger.contains(&first_model));
    assert!(rebuilt.core_ledger.contains(&delivered));
    assert_eq!(rebuilt.core_state, record.core_state);
    let page = storage
        .thread_history_page(&thread_id, &HistoryQuery::default())
        .unwrap();
    assert!(page.messages.iter().any(|message| message.id == special_id));
    storage.load_history_graph().unwrap();

    // Ledger/state update advances without changing stored messages.
    let before_update = storage.counts().unwrap();
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        vec![state("write")],
    );
    assert_eq!(
        storage
            .get_thread(&thread_id)
            .unwrap()
            .unwrap()
            .core_state
            .permissions
            .as_ref()
            .map(|permissions| permissions.allowed.clone()),
        Some(vec!["write".to_owned()])
    );
    assert_eq!(storage.counts().unwrap().messages, before_update.messages);

    // Invalid ledger block reference rolls back the earlier valid update.
    let counts_before_failure = storage.counts().unwrap();
    let missing = MessageId::parse("msg_018f0000-0000-7000-8000-0000000000aa").unwrap();
    let invalid_record = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: root_trigger.clone(),
        },
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::FirstModelRequest,
        0,
        CoreHookOutcome::Appended,
        vec![missing],
    )
    .unwrap();
    let batch = thread_batch(
        &bot_id,
        &thread_id,
        ids.next_segment_id(),
        Some(head.clone()),
        vec![
            state("admin"),
            EventPayload::ThreadHookExecuted(invalid_record),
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
            .core_state
            .permissions
            .as_ref()
            .map(|permissions| permissions.allowed.clone()),
        Some(vec!["write".to_owned()])
    );

    // Fork init carries inherited Thread-scope ledger/core state and ForkInit
    // record; RootTurn/Message scopes are not copied by the storage layer.
    let (fork_thread_id, _, batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        Some(head.clone()),
        false,
        |_, _, _| {
            vec![
                EventPayload::ThreadHookExecuted(thread_init_record.clone()),
                state("read"),
                EventPayload::ThreadHookExecuted(
                    CoreHookExecution::new(
                        CoreHookScope::Thread,
                        CoreHookOwner::Plugin {
                            plugin_id: "memory".to_owned(),
                        },
                        CoreHookStage::ForkInit,
                        0,
                        CoreHookOutcome::Empty,
                        vec![],
                    )
                    .unwrap(),
                ),
            ]
        },
    );
    enqueue_and_flush(&storage, batch);
    let fork_snapshot = storage.thread_recovery_snapshot(&fork_thread_id).unwrap();
    assert_eq!(fork_snapshot.core_ledger.len(), 2);
    assert!(
        fork_snapshot
            .core_ledger
            .iter()
            .all(|record| matches!(record.scope, CoreHookScope::Thread))
    );
    assert_eq!(
        fork_snapshot
            .core_state
            .permissions
            .as_ref()
            .map(|permissions| permissions.allowed.clone()),
        Some(vec!["read".to_owned()])
    );
    let fork_restore = storage.thread_restore_input(&fork_thread_id).unwrap();
    assert_eq!(fork_restore.core_ledger.len(), 2);
    assert!(
        !fork_restore
            .core_ledger
            .iter()
            .any(|record| record.scope != CoreHookScope::Thread)
    );
    storage.load_history_graph().unwrap();
}

#[test]
fn inv_pers_12_terminated_deleted_threads_reject_standalone_close_observation_ledger() {
    // INV-PERS-12 / INV-PLG-6: terminated/deleted threads reject ordinary
    // ledger appends and standalone TurnSettled/ThreadClosed observation
    // batches; observation ledger is only accepted merged with its terminal/
    // delivery batch (see merged batch test in plugin_blocks.rs).
    for deleted in [false, true] {
        let storage = open_manual_memory(32);
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let mut clock = Clock::new();
        let bot_id = setup_bot(&storage, &ids, &mut clock);

        let rejected_thread = ids.next_thread_id();
        let (trigger, payloads) =
            user_message_payloads(&ids, &mut clock, &rejected_thread, "root", true);
        let mut head = create_thread(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &rejected_thread,
            payloads,
        );
        append_thread_payloads(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &rejected_thread,
            &mut head,
            if deleted {
                vec![EventPayload::ThreadDeleted(ThreadDeletedPayload {
                    reason: Some("deleted".to_owned()),
                })]
            } else {
                vec![EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                    reason: Some("terminated".to_owned()),
                    cancelled_open_turns: Vec::new(),
                })]
            },
        );
        let before = storage.counts().unwrap();
        let ordinary = CoreHookExecution::new(
            CoreHookScope::RootTurn {
                trigger_message_id: trigger.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "probe".to_owned(),
            },
            CoreHookStage::FirstModelRequest,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .unwrap();
        let segment = ids.next_segment_id();
        let batch = thread_batch(
            &bot_id,
            &rejected_thread,
            segment,
            Some(head.clone()),
            vec![EventPayload::ThreadHookExecuted(ordinary)],
            &mut clock,
        );
        assert_eq!(
            storage.enqueue_thread(batch).unwrap(),
            EnqueueOutcome::Accepted
        );
        let step = storage.writer_step().unwrap();
        assert!(
            matches!(
                step.outcome,
                WriteOutcome::Failed(StorageError::Conflict(_))
            ),
            "status={} outcome={:?}",
            if deleted { "deleted" } else { "terminated" },
            step.outcome
        );
        assert_eq!(storage.counts().unwrap(), before);

        // Standalone close observation on a fresh same-status thread is also
        // rejected: there is no independent observation batch window.
        let close_thread = ids.next_thread_id();
        let (_trigger2, payloads2) =
            user_message_payloads(&ids, &mut clock, &close_thread, "root2", true);
        let mut close_head = create_thread(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &close_thread,
            payloads2,
        );
        append_thread_payloads(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &close_thread,
            &mut close_head,
            if deleted {
                vec![EventPayload::ThreadDeleted(ThreadDeletedPayload {
                    reason: Some("deleted".to_owned()),
                })]
            } else {
                vec![EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                    reason: Some("terminated".to_owned()),
                    cancelled_open_turns: Vec::new(),
                })]
            },
        );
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
        let before_close = storage.counts().unwrap();
        let segment2 = ids.next_segment_id();
        let close_batch = thread_batch(
            &bot_id,
            &close_thread,
            segment2,
            Some(close_head),
            vec![EventPayload::ThreadHookExecuted(closed)],
            &mut clock,
        );
        assert_eq!(
            storage.enqueue_thread(close_batch).unwrap(),
            EnqueueOutcome::Accepted
        );
        let step = storage.writer_step().unwrap();
        assert!(
            matches!(
                step.outcome,
                WriteOutcome::Failed(StorageError::InvalidEvent(_))
            ),
            "outcome={:?}",
            step.outcome
        );
        assert_eq!(storage.counts().unwrap(), before_close);
    }
}

#[test]
fn inv_plg_6_inv_pers_3_inv_pers_12_active_deleted_and_inbox_delivered_reject_standalone_observation_ledger()
 {
    // INV-PERS-12 / INV-PLG-6 / INV-PERS-3: standalone TurnSettled/ThreadClosed/
    // InboxDelivered observation batches are rejected on active threads and
    // deleted Bot threads; there is no independent observation batch window.
    #[allow(clippy::too_many_arguments)]
    fn assert_rejected(
        storage: &Storage,
        ids: &DeterministicIdGenerator,
        clock: &mut Clock,
        bot_id: &BotId,
        thread_id: &ThreadId,
        parent: &SegmentId,
        record: CoreHookExecution,
        label: &str,
    ) {
        let before = storage.counts().unwrap();
        let batch = thread_batch(
            bot_id,
            thread_id,
            ids.next_segment_id(),
            Some(parent.clone()),
            vec![EventPayload::ThreadHookExecuted(record)],
            clock,
        );
        assert_eq!(
            storage.enqueue_thread(batch).unwrap(),
            EnqueueOutcome::Accepted
        );
        let step = storage.writer_step().unwrap();
        assert!(
            matches!(
                step.outcome,
                WriteOutcome::Failed(StorageError::InvalidEvent(_))
            ),
            "{label} outcome={:?}",
            step.outcome
        );
        assert_eq!(storage.counts().unwrap(), before);
    }

    // Active thread: standalone TurnSettled and InboxDelivered ledgers.
    let storage = open_manual_memory(16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let active_thread = ids.next_thread_id();
    let (trigger, payloads) = user_message_payloads(&ids, &mut clock, &active_thread, "root", true);
    let head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &active_thread,
        payloads,
    );
    let settled = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: trigger.clone(),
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
    assert_rejected(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &active_thread,
        &head,
        settled,
        "active TurnSettled",
    );
    let delivered_thread = ids.next_thread_id();
    let (delivered_trigger, delivered_payloads) =
        user_message_payloads(&ids, &mut clock, &delivered_thread, "root", true);
    let delivered_head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &delivered_thread,
        delivered_payloads,
    );
    let delivered = CoreHookExecution::new(
        CoreHookScope::Message {
            message_id: delivered_trigger,
        },
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::InboxDelivered,
        0,
        CoreHookOutcome::Observed,
        vec![],
    )
    .unwrap();
    assert_rejected(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &delivered_thread,
        &delivered_head,
        delivered,
        "active InboxDelivered",
    );

    // Deleted Bot: standalone ThreadClosed and InboxDelivered ledgers.
    for deliver_ledger in [false, true] {
        let storage = open_manual_memory(16);
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let mut clock = Clock::new();
        let bot_id = setup_bot(&storage, &ids, &mut clock);
        let thread_id = ids.next_thread_id();
        let (trigger, payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "root", true);
        let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, payloads);
        enqueue_bot_and_flush(&storage, bot_deleted(&bot_id, &mut clock));
        let record = if deliver_ledger {
            CoreHookExecution::new(
                CoreHookScope::Message {
                    message_id: trigger,
                },
                CoreHookOwner::Plugin {
                    plugin_id: "probe".to_owned(),
                },
                CoreHookStage::InboxDelivered,
                0,
                CoreHookOutcome::Observed,
                vec![],
            )
            .unwrap()
        } else {
            CoreHookExecution::new(
                CoreHookScope::Thread,
                CoreHookOwner::Plugin {
                    plugin_id: "probe".to_owned(),
                },
                CoreHookStage::ThreadClosed,
                0,
                CoreHookOutcome::Observed,
                vec![],
            )
            .unwrap()
        };
        assert_rejected(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &thread_id,
            &head,
            record,
            if deliver_ledger {
                "deleted bot InboxDelivered"
            } else {
                "deleted bot ThreadClosed"
            },
        );
    }
}
