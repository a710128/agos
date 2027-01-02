//! Writer queue, fail-stop degraded, shutdown drain, volatile rules, schema gate.
//!
//! Covers INV-PERS-2, INV-PERS-7, INV-PERS-9 (storage side), INV-PERS-10,
//! INV-DOM-2, INV-DOM-3, INV-DOM-5, INV-DOM-1 storage ordering semantics.

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;

#[test]
fn inv_pers_2_5_fifo_writer_orders_bot_and_thread_batches_globally() {
    // INV-PERS-2: synchronous enqueue into one global bounded FIFO writer.
    // INV-DOM-5: bot events share the same FIFO writer and never enter thread batches.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 32);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();

    // Bot batch then thread batch for that bot then another bot batch.
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let seg = ids.next_segment_id();
    assert_eq!(
        storage
            .enqueue_bot(bot_created(&bot_id, &mut clock, 10))
            .unwrap(),
        EnqueueOutcome::Accepted
    );
    assert_eq!(
        storage
            .enqueue_thread(thread_batch(
                &bot_id,
                &thread_id,
                seg.clone(),
                None,
                vec![EventPayload::ThreadCreated(ThreadCreatedPayload {
                    title: Some("ordered".to_owned()),
                    parent_thread_id: None,
                    priority: 10,

                    origin: agos_domain::ThreadOrigin::User,
                    created_by_plugin: None,
                })],
                &mut clock,
            ))
            .unwrap(),
        EnqueueOutcome::Accepted
    );
    // Not yet persisted before stepping the manual writer.
    assert_eq!(storage.counts().unwrap().bots, 0);
    assert_eq!(storage.counts().unwrap().threads, 0);
    assert_eq!(storage.diagnostics().queued_batches, 2);

    let first = storage.writer_step().unwrap();
    assert_eq!(first.item_id, Some(1));
    assert_eq!(first.outcome, WriteOutcome::Persisted);
    assert_eq!(storage.counts().unwrap().bots, 1);
    assert_eq!(storage.counts().unwrap().threads, 0);

    let second = storage.writer_step().unwrap();
    assert_eq!(second.item_id, Some(2));
    assert_eq!(second.outcome, WriteOutcome::Persisted);
    assert_eq!(storage.counts().unwrap().threads, 1);
    let bots = storage.list_bots().unwrap();
    assert_eq!(bots.len(), 1);
    assert_eq!(bots[0].bot_id, bot_id);
    assert_eq!(bots[0].status, BotStatus::Active);
    let thread = storage.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(thread.head_segment_id.as_ref(), Some(&seg));
    storage.shutdown().unwrap();
}

#[test]
fn inv_dom_2_3_volatile_batch_is_rejected_without_rows_or_head_advance() {
    // INV-DOM-2: only durable batches carry SegmentMeta.
    // INV-DOM-3: volatile events are never persisted and never create a segment/head.
    let storage = open_manual_memory(16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let seg = ids.next_segment_id();
    let turn_id = ids.next_turn_id();
    let trigger = ids.next_message_id();
    let reply = ids.next_message_id();
    let volatile = ThreadEventBatch::new_volatile(
        thread_id.clone(),
        vec![EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            clock.next(),
            EventPayload::TurnStarted(TurnStartedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger.clone(),
                reply_message_id: reply.clone(),
            }),
        )],
    )
    .unwrap();
    let before = storage.counts().unwrap();
    assert_eq!(
        storage.enqueue_thread(volatile).unwrap_err(),
        StorageError::VolatileBatchNotPersisted
    );
    storage.flush().unwrap();
    assert_eq!(storage.counts().unwrap(), before);

    // Mixed batch: only durable events are stored; volatile events are ignored.
    let mut events = vec![EventPayload::ThreadCreated(ThreadCreatedPayload {
        title: Some("mixed".to_owned()),
        parent_thread_id: None,
        priority: 128,

        origin: agos_domain::ThreadOrigin::User,
        created_by_plugin: None,
    })];
    events.push(EventPayload::TurnStarted(TurnStartedPayload {
        turn_id,
        trigger_message_id: trigger,
        reply_message_id: reply,
    }));
    let mixed = ThreadEventBatch::new_durable(
        thread_id.clone(),
        SegmentMeta {
            segment_id: seg.clone(),
            parent_segment_id: None,
        },
        events
            .into_iter()
            .map(|payload| {
                EventEnvelope::for_thread(bot_id.clone(), thread_id.clone(), clock.next(), payload)
            })
            .collect(),
    )
    .unwrap();
    enqueue_and_flush(&storage, mixed);
    let counts = storage.counts().unwrap();
    assert_eq!(counts.event_log - before.event_log, 1);
    assert_eq!(counts.history_segments - before.history_segments, 1);
    let thread = storage.get_thread(&thread_id).unwrap().unwrap();
    assert_eq!(thread.head_segment_id.as_ref(), Some(&seg));
    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(snapshot.events.len(), 1);
    assert_eq!(snapshot.events[0].kind, EventKind::ThreadCreated);
}

#[test]
fn inv_pers_9_storage_has_zero_rows_for_unwritten_ephemeral_thread() {
    // INV-PERS-9 (storage side): storage exposes no ephemeral special rows; a
    // thread that never gets durable batches leaves zero storage rows, and a
    // pure volatile batch is rejected without creating any row.
    let mut storage = open_manual_memory(8);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let ephemeral_thread = ids.next_thread_id();
    let before = storage.counts().unwrap();
    assert!(storage.get_thread(&ephemeral_thread).unwrap().is_none());
    let volatile = ThreadEventBatch::new_volatile(
        ephemeral_thread.clone(),
        vec![EventEnvelope::for_thread(
            bot_id,
            ephemeral_thread.clone(),
            clock.next(),
            EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                turn_id: ids.next_turn_id(),
                reply_message_id: ids.next_message_id(),
                block_index: 0,
                delta: "x".to_owned(),
            }),
        )],
    )
    .unwrap();
    assert_eq!(
        storage.enqueue_thread(volatile).unwrap_err(),
        StorageError::VolatileBatchNotPersisted
    );
    assert_eq!(storage.counts().unwrap(), before);
    assert!(storage.thread_history(&ephemeral_thread).is_err());
    storage.shutdown().unwrap();
}

#[test]
fn inv_pers_7_write_failure_degrades_thread_stops_later_batches_and_recovers_tail() {
    // INV-PERS-7: write failure degrades only that thread; later batches are
    // dropped with diagnostics, never skip the failed batch, other threads work,
    // and reopening returns to the last successfully persisted batch.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 32);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_a = ids.next_thread_id();
    let thread_b = ids.next_thread_id();
    let (item_a, payload_a) = user_message_payloads(&ids, &mut clock, &thread_a, "a1", true);
    let mut head_a = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_a, payload_a);
    let (item_b, payload_b) = user_message_payloads(&ids, &mut clock, &thread_b, "b1", true);
    let mut head_b = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_b, payload_b);
    let _ = (item_a, item_b);

    // Queue two batches for thread A: the first fails, the second must be dropped
    // as a subsequent batch instead of skipping the failed batch.
    let seg_a_next = ids.next_segment_id();
    let (_, payloads_a2) = user_message_payloads(&ids, &mut clock, &thread_a, "a2", true);
    let batch_a2 = thread_batch(
        &bot_id,
        &thread_a,
        seg_a_next.clone(),
        Some(head_a.clone()),
        payloads_a2,
        &mut clock,
    );
    let seg_a_third = ids.next_segment_id();
    let (_, payloads_a3) = user_message_payloads(&ids, &mut clock, &thread_a, "a3", true);
    let batch_a3 = thread_batch(
        &bot_id,
        &thread_a,
        seg_a_third.clone(),
        Some(seg_a_next.clone()),
        payloads_a3,
        &mut clock,
    );
    let batch_a3_after_shutdown = batch_a3.clone();
    storage.inject_write_failure_nth(1);
    assert_eq!(
        storage.enqueue_thread(batch_a2).unwrap(),
        EnqueueOutcome::Accepted
    );
    assert_eq!(
        storage.enqueue_thread(batch_a3).unwrap(),
        EnqueueOutcome::Accepted
    );
    let counts_before = storage.counts().unwrap();
    let first = storage.writer_step().unwrap();
    assert!(first.item_id.is_some());
    assert!(matches!(first.outcome, WriteOutcome::Failed(_)));
    let second = storage.writer_step().unwrap();
    assert!(second.item_id.is_some());
    assert_eq!(second.outcome, WriteOutcome::DroppedDegraded);
    assert_eq!(storage.counts().unwrap(), counts_before);

    let diag = storage.diagnostics();
    assert!(diag.degraded_threads.contains(&thread_a));
    assert!(!diag.degraded_threads.contains(&thread_b));
    assert_eq!(diag.failed_batches, 1);
    assert_eq!(diag.dropped_batches, 1);
    assert!(
        diag.last_error
            .as_ref()
            .is_some_and(|d| d.thread_id.as_ref() == Some(&thread_a))
    );

    // Later batches for A are rejected/dropped at enqueue and never persist.
    let seg_a_late = ids.next_segment_id();
    let (_, payloads_a_late) = user_message_payloads(&ids, &mut clock, &thread_a, "a4", true);
    let late = thread_batch(
        &bot_id,
        &thread_a,
        seg_a_late.clone(),
        Some(seg_a_next.clone()),
        payloads_a_late,
        &mut clock,
    );
    assert_eq!(
        storage.enqueue_thread(late).unwrap(),
        EnqueueOutcome::DroppedDegraded
    );
    storage.flush().unwrap();
    assert_eq!(storage.counts().unwrap(), counts_before);

    // Other thread B persists normally.
    let (_, payloads_b2) = user_message_payloads(&ids, &mut clock, &thread_b, "b2", true);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_b,
        &mut head_b,
        payloads_b2,
    );
    assert_eq!(storage.thread_history(&thread_b).unwrap().len(), 2);
    assert_eq!(storage.thread_history(&thread_a).unwrap().len(), 1);
    storage.shutdown().unwrap();
    // Closed precedence is consistent even for an already degraded thread.
    assert_eq!(
        storage.enqueue_thread(batch_a3_after_shutdown).unwrap_err(),
        StorageError::Closed
    );

    // Reopen: thread A is back at the last successfully persisted batch, and the
    // dropped tail batches never appear. Degraded state is in-process only.
    let mut reopened = open_manual(&dir.db_path(), 32);
    assert_eq!(reopened.thread_history(&thread_a).unwrap().len(), 1);
    assert_eq!(reopened.thread_history(&thread_b).unwrap().len(), 2);
    let thread_a_row = reopened.get_thread(&thread_a).unwrap().unwrap();
    assert_eq!(thread_a_row.head_segment_id.as_ref(), Some(&head_a));
    assert!(!reopened.is_thread_degraded(&thread_a));
    // A new process can persist a new batch off the last durable head.
    let (_, payloads_new) = user_message_payloads(&ids, &mut clock, &thread_a, "a-new", true);
    append_thread_payloads(
        &reopened,
        &ids,
        &mut clock,
        &bot_id,
        &thread_a,
        &mut head_a,
        payloads_new,
    );
    assert_eq!(reopened.thread_history(&thread_a).unwrap().len(), 2);
    reopened.shutdown().unwrap();
}

#[test]
fn inv_pers_7_bot_stream_degradation_is_bot_scoped() {
    // Bot events degrade at bot scope; thread persistence for that bot is unaffected.
    let storage = open_manual_memory(16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let other_bot = ids.next_bot_id();
    enqueue_bot_and_flush(&storage, bot_created(&other_bot, &mut clock, 200));

    storage.inject_write_failure();
    assert_eq!(
        storage
            .enqueue_bot(bot_deleted(&bot_id, &mut clock))
            .unwrap(),
        EnqueueOutcome::Accepted
    );
    storage.flush().unwrap();
    let diag = storage.diagnostics();
    assert!(diag.degraded_bots.contains(&bot_id));
    assert_eq!(diag.failed_batches, 1);
    assert_eq!(
        storage.get_bot(&bot_id).unwrap().unwrap().status,
        BotStatus::Active
    );
    assert_eq!(
        storage
            .enqueue_bot(bot_deleted(&bot_id, &mut clock))
            .unwrap(),
        EnqueueOutcome::DroppedDegraded
    );
    // Other bot events still persist.
    enqueue_bot_and_flush(&storage, bot_deleted(&other_bot, &mut clock));
    assert_eq!(
        storage.get_bot(&other_bot).unwrap().unwrap().status,
        BotStatus::Deleted
    );
    // Thread batches for the degraded-bot scope still persist independently.
    let thread_id = ids.next_thread_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "hello", true);
    create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, payloads);
    assert_eq!(storage.thread_history(&thread_id).unwrap().len(), 1);
}

#[test]
fn inv_pers_2_7_queue_full_drops_whole_batch_and_degrades_owner() {
    // INV-PERS-2 bounded queue (small capacity injection); full => whole batch
    // dropped with diagnostics. INV-PERS-7: owner degrades and later batches drop.
    let storage = open_manual_memory(2);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let (_, first_payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "m1", true);
    let head0 = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        first_payloads,
    );
    let seg1 = ids.next_segment_id();
    let (_, p1) = user_message_payloads(&ids, &mut clock, &thread_id, "m2", true);
    let b1 = thread_batch(
        &bot_id,
        &thread_id,
        seg1.clone(),
        Some(head0.clone()),
        p1,
        &mut clock,
    );
    let seg2 = ids.next_segment_id();
    let (_, p2) = user_message_payloads(&ids, &mut clock, &thread_id, "m3", true);
    let b2 = thread_batch(
        &bot_id,
        &thread_id,
        seg2.clone(),
        Some(seg1.clone()),
        p2,
        &mut clock,
    );
    let seg3 = ids.next_segment_id();
    let (_, p3) = user_message_payloads(&ids, &mut clock, &thread_id, "m4", true);
    let b3 = thread_batch(
        &bot_id,
        &thread_id,
        seg3.clone(),
        Some(seg2.clone()),
        p3,
        &mut clock,
    );
    assert_eq!(
        storage.enqueue_thread(b1).unwrap(),
        EnqueueOutcome::Accepted
    );
    assert_eq!(
        storage.enqueue_thread(b2).unwrap(),
        EnqueueOutcome::Accepted
    );
    assert_eq!(
        storage.enqueue_thread(b3).unwrap(),
        EnqueueOutcome::DroppedQueueFull
    );
    let diag = storage.diagnostics();
    assert!(diag.degraded_threads.contains(&thread_id));
    assert_eq!(diag.dropped_batches, 1);
    assert_eq!(
        diag.last_error.as_ref().unwrap().kind,
        DiagnosticKind::QueueFull
    );
    let seg4 = ids.next_segment_id();
    let (_, p4) = user_message_payloads(&ids, &mut clock, &thread_id, "m5", true);
    let b4 = thread_batch(&bot_id, &thread_id, seg4, Some(seg3), p4, &mut clock);
    assert_eq!(
        storage.enqueue_thread(b4).unwrap(),
        EnqueueOutcome::DroppedDegraded
    );
    // The two earlier accepted batches were queued before the gap and persist;
    // the dropped batch and all later batches never persist.
    storage.flush().unwrap();
    assert_eq!(storage.thread_history(&thread_id).unwrap().len(), 3);
    assert_eq!(storage.counts().unwrap().history_segments, 3);
}

#[test]
fn inv_pers_10_shutdown_and_flush_drain_queued_batches() {
    // INV-PERS-10: shutdown drains the queue before stopping the writer; flush is
    // a barrier; enqueue after shutdown is explicitly rejected.
    let dir = TempDir::new();
    let mut storage = Storage::open_with_options(dir.db_path(), background_options(128)).unwrap();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    // Enqueue bot creation synchronously; flush barrier waits for persistence.
    let bot_id = ids.next_bot_id();
    storage
        .enqueue_bot(bot_created(&bot_id, &mut clock, 128))
        .unwrap();
    storage.flush().unwrap();
    assert_eq!(storage.counts().unwrap().bots, 1);

    // Enqueue many thread batches and shut down immediately; no tail may be lost.
    let thread_id = ids.next_thread_id();
    let mut head: Option<SegmentId>;
    let mut item = ids.next_message_id();
    let mut payloads = inbox_payloads(
        &item,
        &thread_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("m0", Provenance::User),
        None,
        &mut clock,
    );
    payloads.insert(
        0,
        EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: Some("drain".to_owned()),
            parent_thread_id: None,
            priority: 128,

            origin: agos_domain::ThreadOrigin::User,
            created_by_plugin: None,
        }),
    );
    let seg = ids.next_segment_id();
    storage
        .enqueue_thread(thread_batch(
            &bot_id,
            &thread_id,
            seg.clone(),
            None,
            payloads,
            &mut clock,
        ))
        .unwrap();
    head = Some(seg);
    for index in 1..40 {
        item = ids.next_message_id();
        let payloads = inbox_payloads(
            &item,
            &thread_id,
            ItemType::User,
            Delivery::Steer,
            true,
            MessageSource::User,
            text_blocks(&format!("m{index}"), Provenance::User),
            None,
            &mut clock,
        );
        let next_seg = ids.next_segment_id();
        storage
            .enqueue_thread(thread_batch(
                &bot_id,
                &thread_id,
                next_seg.clone(),
                head.clone(),
                payloads,
                &mut clock,
            ))
            .unwrap();
        head = Some(next_seg);
    }
    storage.shutdown().unwrap();
    assert_eq!(
        storage
            .enqueue_bot(bot_deleted(&bot_id, &mut clock))
            .unwrap_err(),
        StorageError::Closed
    );
    drop(storage);
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.thread_history(&thread_id).unwrap().len(), 40);
    assert_eq!(reopened.counts().unwrap().history_segments, 40);
}

#[test]
fn inv_pers_10_manual_shutdown_drains_and_drop_in_background_drains() {
    // Manual shutdown drains queued items; Drop in background mode performs a
    // best-effort drain-and-join instead of panicking or losing the tail.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = ids.next_bot_id();
    storage
        .enqueue_bot(bot_created(&bot_id, &mut clock, 128))
        .unwrap();
    // Manual shutdown without explicit flush drains.
    storage.shutdown().unwrap();
    assert_eq!(storage.counts().unwrap().bots, 1);
    drop(storage);

    let dir2 = TempDir::new();
    {
        let storage = Storage::open_with_options(dir2.db_path(), background_options(1)).unwrap();
        let bot_id = ids.next_bot_id();
        // Capacity 1: enqueue one batch then drop without explicit shutdown.
        storage
            .enqueue_bot(bot_created(&bot_id, &mut clock, 128))
            .unwrap();
    }
    let reopened = open_manual(&dir2.db_path(), 4);
    assert_eq!(reopened.list_bots().unwrap().len(), 1);
}

#[test]
fn inv_pers_2_publish_is_o1_while_writer_is_paused() {
    // INV-PERS-2: enqueue does not wait for SQLite or the writer. Pausing the
    // background writer gives deterministic proof without sleeps.
    let mut storage = Storage::open_in_memory_with_options(background_options(8)).unwrap();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = ids.next_bot_id();
    storage
        .enqueue_bot(bot_created(&bot_id, &mut clock, 128))
        .unwrap();
    storage.flush().unwrap();
    storage.pause_writer();
    assert!(storage.writer_paused());
    let thread_id = ids.next_thread_id();
    let mut head: Option<SegmentId> = None;
    for index in 0..4 {
        let (item_id, mut payloads) =
            user_message_payloads(&ids, &mut clock, &thread_id, &format!("p{index}"), true);
        if index == 0 {
            payloads.insert(
                0,
                EventPayload::ThreadCreated(ThreadCreatedPayload {
                    title: Some("paused".to_owned()),
                    parent_thread_id: None,
                    priority: 128,

                    origin: agos_domain::ThreadOrigin::User,
                    created_by_plugin: None,
                }),
            );
        }
        let _ = item_id;
        let seg = ids.next_segment_id();
        assert_eq!(
            storage
                .enqueue_thread(thread_batch(
                    &bot_id,
                    &thread_id,
                    seg.clone(),
                    head.clone(),
                    payloads,
                    &mut clock,
                ))
                .unwrap(),
            EnqueueOutcome::Accepted
        );
        head = Some(seg);
    }
    // Enqueues returned while writer is paused; they are still only queued.
    let diag = storage.diagnostics();
    assert_eq!(diag.queued_batches, 4);
    assert_eq!(diag.processed_batches, 1);
    assert_eq!(storage.counts().unwrap().threads, 0);
    storage.resume_writer();
    storage.flush().unwrap();
    assert_eq!(storage.thread_history(&thread_id).unwrap().len(), 4);
    storage.shutdown().unwrap();
}

#[test]
fn inv_pers_2_10_flush_while_background_writer_paused_returns_error_not_block() {
    // INV-PERS-2, INV-PERS-10: flush must not wait forever on a paused writer;
    // it returns WriterPaused while the batch stays queued, then succeeds after resume.
    let mut storage = Storage::open_in_memory_with_options(background_options(8)).unwrap();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = ids.next_bot_id();
    storage.pause_writer();
    assert!(storage.writer_paused());
    assert_eq!(
        storage
            .enqueue_bot(bot_created(&bot_id, &mut clock, 128))
            .unwrap(),
        EnqueueOutcome::Accepted
    );
    assert_eq!(storage.flush().unwrap_err(), StorageError::WriterPaused);
    let diag = storage.diagnostics();
    assert_eq!(diag.queued_batches, 1);
    assert_eq!(storage.counts().unwrap().bots, 0);
    storage.resume_writer();
    storage.flush().unwrap();
    assert_eq!(storage.counts().unwrap().bots, 1);
    storage.shutdown().unwrap();
}

#[test]
fn schema_old_data_directory_is_rejected_and_new_schema_version_matches() {
    use rusqlite::Connection;

    let dir = TempDir::new();
    let db = dir.db_path();
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE legacy_rows (id INTEGER PRIMARY KEY);")
            .unwrap();
    }
    let error = Storage::open(&db).err().expect("old directory rejected");
    assert!(matches!(
        error,
        StorageError::UnsupportedSchema {
            found: None,
            expected: CURRENT_SCHEMA_VERSION
        }
    ));
    assert!(error.to_string().contains("create a new data directory"));

    let dir2 = TempDir::new();
    let db2 = dir2.db_path();
    {
        let conn = Connection::open(&db2).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO schema_meta (key, value) VALUES ('schema_version', '1');",
        )
        .unwrap();
    }
    for old_version in ["1", "2", "3", "4"] {
        let dir_old = TempDir::new();
        let db_old = dir_old.db_path();
        {
            let conn = Connection::open(&db_old).unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO schema_meta (key, value) VALUES ('schema_version', '{old_version}');"
            ))
            .unwrap();
        }
        let error = Storage::open(&db_old)
            .err()
            .expect("wrong schema version rejected");
        assert!(matches!(
            error,
            StorageError::UnsupportedSchema {
                found: Some(ref found),
                expected: CURRENT_SCHEMA_VERSION
            } if found == old_version
        ));
    }

    let dir_bad = TempDir::new();
    let db_bad = dir_bad.db_path();
    {
        let conn = Connection::open(&db_bad).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO schema_meta (key, value) VALUES ('schema_version', 'not-a-version');",
        )
        .unwrap();
    }
    let error = Storage::open(&db_bad)
        .err()
        .expect("unparseable schema version rejected");
    assert!(matches!(
        error,
        StorageError::UnsupportedSchema {
            found: Some(ref found),
            expected: CURRENT_SCHEMA_VERSION
        } if found == "not-a-version"
    ));
    assert!(error.to_string().contains("not-a-version"));

    let dir3 = TempDir::new();
    let storage = open_manual(&dir3.db_path(), 4);
    assert_eq!(storage.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    assert_eq!(CURRENT_SCHEMA_VERSION, 5);
}
