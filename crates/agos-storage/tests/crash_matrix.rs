//! Fourteen deterministic crash/ordering scenarios for storage batches.
//!
//! Covers INV-PERS-1, INV-PERS-3, INV-PERS-4, INV-PERS-5, INV-PERS-6,
//! INV-PERS-7, INV-PERS-9, INV-HIST-1, INV-HIST-2, INV-HIST-3, INV-HIST-5,
//! INV-HIST-6, INV-DOM-1.

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;
use rusqlite::Connection;

fn raw_connection(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).expect("open raw sqlite");
    conn.execute_batch(
        "DROP TRIGGER IF EXISTS event_log_no_update;
         DROP TRIGGER IF EXISTS event_log_no_delete;",
    )
    .expect("drop append-only triggers for corruption fixture");
    conn
}

fn reorder_segment_event_seqs(conn: &Connection, ordered_segments: &[SegmentId]) {
    // Keep bot events first in their existing order, then assign contiguous
    // seq values to segments in the requested global order (within each segment
    // keeping its existing event order).
    let mut bot_seqs: Vec<i64> = {
        let mut stmt = conn
            .prepare("SELECT seq FROM event_log WHERE segment_id IS NULL ORDER BY seq ASC")
            .unwrap();
        let rows = stmt.query_map([], |row| row.get::<_, i64>(0)).unwrap();
        rows.map(Result::unwrap).collect()
    };
    let mut new_assignments: Vec<(i64, i64)> = Vec::new();
    let mut next_seq = 1_i64;
    for seq in bot_seqs.drain(..) {
        new_assignments.push((seq, next_seq));
        next_seq += 1;
    }
    for segment in ordered_segments {
        let mut stmt = conn
            .prepare("SELECT seq FROM event_log WHERE segment_id = ?1 ORDER BY seq ASC")
            .unwrap();
        let rows = stmt
            .query_map([segment.as_str()], |row| row.get::<_, i64>(0))
            .unwrap();
        let old: Vec<i64> = rows.map(Result::unwrap).collect();
        assert!(!old.is_empty(), "segment {segment} has events");
        for seq in old {
            new_assignments.push((seq, next_seq));
            next_seq += 1;
        }
    }
    conn.execute_batch("UPDATE event_log SET seq = seq + 1000000;")
        .unwrap();
    for (old, new) in new_assignments {
        conn.execute(
            "UPDATE event_log SET seq = ?1 WHERE seq = ?2",
            rusqlite::params![new, old + 1_000_000],
        )
        .unwrap();
    }
}

fn delete_segment_events(conn: &Connection, segment: &SegmentId) {
    conn.execute(
        "DELETE FROM event_log WHERE segment_id = ?1",
        rusqlite::params![segment.as_str()],
    )
    .unwrap();
}

fn delete_segment_both(conn: &Connection, segment: &SegmentId) {
    delete_segment_events(conn, segment);
    conn.execute(
        "DELETE FROM history_segments WHERE segment_id = ?1",
        rusqlite::params![segment.as_str()],
    )
    .unwrap();
}

#[test]
fn scenario_01_crash_before_source_prefix_write_leaves_no_fork() {
    // INV-PERS-1, INV-HIST-1: queued-but-uncommitted source batch is dropped on
    // crash; no source rows and no fork exist.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let counts_before = storage.counts().unwrap();
    let source_id = ids.next_thread_id();
    let seg = ids.next_segment_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &source_id, "never", true);
    let mut all = vec![EventPayload::ThreadCreated(ThreadCreatedPayload {
        title: Some("source".to_owned()),
        parent_thread_id: None,
        priority: 128,

        origin: agos_domain::ThreadOrigin::User,
    })];
    all.extend(payloads);
    storage
        .enqueue_thread(thread_batch(
            &bot_id, &source_id, seg, None, all, &mut clock,
        ))
        .unwrap();
    // Manual Drop discards queued items (simulated crash before write).
    drop(storage);
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.counts().unwrap(), counts_before);
    assert!(reopened.get_thread(&source_id).unwrap().is_none());
    reopened.validate_history_graph().unwrap();
}

#[test]
fn scenario_02_source_prefix_persisted_fork_not_published() {
    // INV-PERS-3, INV-HIST-2: source prefix persists atomically; crash before
    // fork init publish leaves no fork or dangling segment.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &source_id, "prefix", true);
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, payloads);
    let counts = storage.counts().unwrap();
    drop(storage);
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.counts().unwrap(), counts);
    assert_eq!(reopened.thread_history(&source_id).unwrap().len(), 1);
    assert_eq!(
        reopened
            .get_thread(&source_id)
            .unwrap()
            .unwrap()
            .head_segment_id,
        Some(head)
    );
    assert_eq!(reopened.counts().unwrap().forks, 0);
    assert!(reopened.list_forks().unwrap().is_empty());
    reopened.validate_history_graph().unwrap();
}

#[test]
fn scenario_03_source_batch_queued_uncommitted_and_fork_queued_then_crash() {
    // INV-PERS-1, INV-PERS-7: queued source tail batch and queued fork init are
    // both discarded on crash; source reopens at the previous persisted batch.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "m0", true);
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let counts_before = storage.counts().unwrap();

    let next_seg = ids.next_segment_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &source_id, "m1", true);
    let source_batch = thread_batch(
        &bot_id,
        &source_id,
        next_seg.clone(),
        Some(head.clone()),
        payloads,
        &mut clock,
    );
    let (fork_id, _fork_seg, fork_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(next_seg),
        true,
        |_, _, _| Vec::new(),
    );
    storage.enqueue_thread(source_batch).unwrap();
    storage.enqueue_thread(fork_batch).unwrap();
    assert_eq!(storage.counts().unwrap(), counts_before);
    drop(storage); // crash: manual queue discarded, no SQLite commit

    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.counts().unwrap(), counts_before);
    assert_eq!(reopened.thread_history(&source_id).unwrap().len(), 1);
    assert!(reopened.get_thread(&fork_id).unwrap().is_none());
    assert_eq!(
        reopened
            .get_thread(&source_id)
            .unwrap()
            .unwrap()
            .head_segment_id,
        Some(head.clone())
    );
    reopened.validate_history_graph().unwrap();
    let _ = head;
    // Source can continue from its last persisted head after restart.
    let mut head = reopened
        .get_thread(&source_id)
        .unwrap()
        .unwrap()
        .head_segment_id
        .unwrap();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &source_id, "m2", true);
    append_thread_payloads(
        &reopened, &ids, &mut clock, &bot_id, &source_id, &mut head, payloads,
    );
    assert_eq!(reopened.thread_history(&source_id).unwrap().len(), 2);
}

#[test]
fn scenario_04_source_write_failure_makes_fork_init_rejected_with_zero_rows() {
    // INV-PERS-1, INV-PERS-3, INV-PERS-7: source batch rolls back on fault; fork
    // init then fails parent validation and rolls back with zero fork rows.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "base", true);
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let counts_before = storage.counts().unwrap();

    let missing_seg = ids.next_segment_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &source_id, "lost", true);
    let source_batch = thread_batch(
        &bot_id,
        &source_id,
        missing_seg.clone(),
        Some(head.clone()),
        payloads,
        &mut clock,
    );
    let (fork_id, _fork_seg, fork_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(missing_seg),
        true,
        |_, _, _| Vec::new(),
    );
    storage.inject_write_failure();
    storage.enqueue_thread(source_batch).unwrap();
    storage.enqueue_thread(fork_batch).unwrap();
    let first_step = storage.writer_step().unwrap();
    assert!(matches!(first_step.outcome, WriteOutcome::Failed(_)));
    let second_step = storage.writer_step().unwrap();
    assert!(matches!(second_step.outcome, WriteOutcome::Failed(_)));
    assert_eq!(storage.counts().unwrap(), counts_before);
    let diag = storage.diagnostics();
    assert!(diag.degraded_threads.contains(&source_id));
    assert!(diag.degraded_threads.contains(&fork_id));
    assert_eq!(diag.failed_batches, 2);
    assert!(storage.get_thread(&fork_id).unwrap().is_none());
    assert!(storage.list_forks().unwrap().is_empty());
    storage.shutdown().unwrap();
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.counts().unwrap(), counts_before);
    assert!(reopened.get_thread(&fork_id).unwrap().is_none());
    assert_eq!(reopened.thread_history(&source_id).unwrap().len(), 1);
    reopened.validate_history_graph().unwrap();
}

#[test]
fn scenario_05_fork_persisted_then_source_tail_not_persisted_keeps_prefix_frozen() {
    // INV-HIST-1, INV-HIST-3, INV-HIST-4: fork prefix is frozen at capture head;
    // a lost source tail batch neither appears in source nor affects fork.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "captured", true);
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let (fork_id, fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(head.clone()),
    );
    let fork_before = storage.thread_history(&fork_id).unwrap();

    let lost_seg = ids.next_segment_id();
    let (_, tail_payloads) = user_message_payloads(&ids, &mut clock, &source_id, "lost-tail", true);
    let tail = thread_batch(
        &bot_id,
        &source_id,
        lost_seg,
        Some(head.clone()),
        tail_payloads,
        &mut clock,
    );
    storage.enqueue_thread(tail).unwrap();
    drop(storage); // crash before writer commit

    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.thread_history(&source_id).unwrap().len(), 1);
    assert_eq!(reopened.thread_history(&fork_id).unwrap(), fork_before);
    assert_eq!(fork_before.len(), 2); // source message + fork hint
    assert_eq!(
        reopened
            .get_thread(&fork_id)
            .unwrap()
            .unwrap()
            .head_segment_id,
        Some(fork_head)
    );
    // Source append after restart creates a new segment but leaves fork frozen.
    let (_, tail_payloads) =
        user_message_payloads(&ids, &mut clock, &source_id, "after-restart", true);
    append_thread_payloads(
        &reopened,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        &mut head,
        tail_payloads,
    );
    assert_eq!(reopened.thread_history(&source_id).unwrap().len(), 2);
    assert_eq!(reopened.thread_history(&fork_id).unwrap(), fork_before);
    reopened.validate_history_graph().unwrap();
}

#[test]
fn scenario_06_reversed_global_seq_still_uses_segment_chain_order_and_error_context() {
    // INV-PERS-5, INV-DOM-1, INV-HIST-6: raw global seq order is reordered so
    // fork init precedes a source prefix segment; rebuild/query/error-context
    // still follow segment chain order and never compare global seq.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
    let turn0 = ids.next_turn_id();
    let reply0 = ids.next_message_id();
    let mut s1_payloads = inbox_payloads(
        &u0,
        &source_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("u0", Provenance::User),
        None,
        &mut clock,
    );
    s1_payloads.push(EventPayload::ModelRequested(ModelRequestedPayload {
        turn_id: turn0.clone(),
        trigger_message_id: u0.clone(),
        reply_message_id: reply0.clone(),
        message_ids: vec![u0.clone(), reply0.clone()],
    }));
    let s1 = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, s1_payloads);
    let mut source_head = s1.clone();
    let (u2, s2_payloads) = user_message_payloads(&ids, &mut clock, &source_id, "u2", true);
    let s2 = append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        &mut source_head,
        s2_payloads,
    );
    // Fork captures source head S2 and appends a history-only cancelled model
    // failure closure in its init segment.
    let (fork_id, f1, fork_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(s2.clone()),
        true,
        |_, _, _| {
            vec![EventPayload::ModelFailed(ModelFailedPayload {
                turn_id: turn0.clone(),
                trigger_message_id: u0.clone(),
                reply_message_id: reply0.clone(),
                error: TerminalErrorRef::non_retryable(
                    Some("cancelled".to_owned()),
                    "model cancelled at fork",
                ),
            })]
        },
    );
    enqueue_and_flush(&storage, fork_batch);
    let mut fork_head = f1.clone();
    let (uf, f2_payloads) = user_message_payloads(&ids, &mut clock, &fork_id, "uf", false);
    let f2 = append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        f2_payloads,
    );
    storage.shutdown().unwrap();

    // Reorder global seq to S1, F1, S2, F2 while parent chain is S1->S2->F1->F2.
    {
        let conn = raw_connection(&dir.db_path());
        reorder_segment_event_seqs(&conn, &[s1.clone(), f1.clone(), s2.clone(), f2.clone()]);
        let f1_min: i64 = conn
            .query_row(
                "SELECT MIN(seq) FROM event_log WHERE segment_id = ?1",
                rusqlite::params![f1.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        let s2_max: i64 = conn
            .query_row(
                "SELECT MAX(seq) FROM event_log WHERE segment_id = ?1",
                rusqlite::params![s2.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            f1_min < s2_max,
            "fixture must invert fork tail vs source prefix seq"
        );
    }
    let storage = open_manual(&dir.db_path(), 16);
    let report = storage.rebuild_projections().unwrap();
    assert_eq!(report.segments_rebuilt, 4);
    storage.validate_history_graph().unwrap();
    let graph = storage.load_history_graph().unwrap();
    assert_eq!(graph.segments.len(), 4);

    // Logical fork order is S1(U0), S2(U2), F1(hint), F2(Uf), not global seq.
    let history = storage.thread_history(&fork_id).unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(history[0].id, u0);
    assert_eq!(history[1].id, u2);
    assert_eq!(history[3].id, uf);
    assert!(history.iter().all(|message| message.thread_id == fork_id));

    // The closure error lies after U2 and before Uf in chain order. If global
    // seq (S1,F1,S2,F2) were used, U2 would be wrongly chosen as next user.
    let error = storage
        .error_context_for_message(&fork_id, &uf)
        .unwrap()
        .expect("Uf is next user after closure error in chain order");
    assert_eq!(error.message, "model cancelled at fork");
    assert_eq!(
        storage.error_context_for_message(&fork_id, &u2).unwrap(),
        None
    );
    let terminal = storage.thread_terminal_error(&fork_id).unwrap().unwrap();
    assert_eq!(terminal.error.message, "model cancelled at fork");
    assert_eq!(terminal.target_message_id, Some(uf.clone()));
    let projections = storage.message_projections(&fork_id).unwrap();
    let uf_proj = projections.iter().find(|p| p.message.id == uf).unwrap();
    assert_eq!(
        uf_proj.error_context.as_ref().unwrap().message,
        "model cancelled at fork"
    );
}

#[test]
fn scenario_07_fork_init_mid_transaction_failure_rolls_back_all_rows() {
    // INV-PERS-1, INV-PERS-3: a validation failure on a later event in the fork
    // init batch rolls back thread.created/thread.forked/segment/events/messages.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "base", true);
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let counts_before = storage.counts().unwrap();

    let (fork_id, _seg, bad_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(head),
        false,
        |fork_thread, ids, clock| {
            // Valid enqueue followed by a mismatched inbox.delivered item_type.
            let item_id = ids.next_message_id();
            let ts = clock.next();
            let item = InboxItem::new(
                item_id.clone(),
                ItemType::User,
                Delivery::Steer,
                true,
                MessageSource::User,
                text_blocks("inconsistent", Provenance::User),
                item_id.as_str(),
                ts,
            );
            let message = Message::from_parts(
                item_id.clone(),
                fork_thread.clone(),
                MessageSource::User,
                Some(ItemType::Synthetic),
                text_blocks("inconsistent", Provenance::User),
                true,
                item_id.as_str(),
                None,
                ts,
            );
            vec![
                EventPayload::InboxEnqueued(InboxEnqueuedPayload { item }),
                EventPayload::InboxDelivered(InboxDeliveredPayload {
                    inbox_id: item_id,
                    item_type: ItemType::User,
                    message,
                }),
            ]
        },
    );
    enqueue_and_flush_direct_expect_failure(&storage, bad_batch, &fork_id);
    assert_eq!(storage.counts().unwrap(), counts_before);
    assert!(storage.get_thread(&fork_id).unwrap().is_none());
    assert!(storage.list_forks().unwrap().is_empty());
    storage.shutdown().unwrap();
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.counts().unwrap(), counts_before);
    assert!(reopened.get_thread(&fork_id).unwrap().is_none());
    reopened.validate_history_graph().unwrap();
}

fn enqueue_and_flush_direct_expect_failure(
    storage: &Storage,
    batch: ThreadEventBatch,
    fork_id: &ThreadId,
) {
    assert_eq!(
        storage.enqueue_thread(batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert!(storage.is_thread_degraded(fork_id));
}

#[test]
fn scenario_08_fork_persisted_but_source_prefix_missing_fails_closed() {
    // INV-PERS-6, INV-PERS-3: missing source prefix segment content makes graph
    // load, history query, and rebuild fail closed with explicit diagnostics.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "prefix", true);
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let (fork_id, _fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(head.clone()),
    );
    storage.shutdown().unwrap();

    // Corrupt DB: remove source prefix event rows while keeping the segment row.
    {
        let conn = raw_connection(&dir.db_path());
        delete_segment_events(&conn, &head);
    }
    let storage = open_manual(&dir.db_path(), 16);
    let graph_error = storage.load_history_graph().unwrap_err();
    assert!(matches!(graph_error, StorageError::CorruptHistory { .. }));
    assert!(graph_error.to_string().contains(head.as_str()));
    let history_error = storage.thread_history(&fork_id).unwrap_err();
    assert!(matches!(history_error, StorageError::CorruptHistory { .. }));
    let rebuild_error = storage.rebuild_projections().unwrap_err();
    assert!(matches!(rebuild_error, StorageError::CorruptHistory { .. }));

    // Also fail closed when the source segment metadata row is removed entirely.
    let dir2 = TempDir::new();
    let mut storage2 = open_manual(&dir2.db_path(), 16);
    let bot_id = setup_bot(&storage2, &ids, &mut clock);
    let source2 = ids.next_thread_id();
    let (_, first2) = user_message_payloads(&ids, &mut clock, &source2, "prefix", true);
    let head2 = create_thread(&storage2, &ids, &mut clock, &bot_id, &source2, first2);
    let (fork2, _) = fork_init_simple(
        &storage2,
        &ids,
        &mut clock,
        &bot_id,
        &source2,
        Some(head2.clone()),
    );
    storage2.shutdown().unwrap();
    {
        let conn = raw_connection(&dir2.db_path());
        delete_segment_both(&conn, &head2);
    }
    let storage2 = open_manual(&dir2.db_path(), 16);
    let error = storage2.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    let error = storage2.thread_history(&fork2).unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
}

#[test]
fn scenario_09_fork_of_fork_chain_order_reverse_seq_and_missing_middle() {
    // INV-PERS-5, INV-PERS-6, INV-HIST-2, INV-HIST-5: fork-of-fork chain is
    // linear; reverse global seq still queries parent-first; missing middle fails closed.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "root", true);
    let s1 = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let (fork1_id, f1) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(s1.clone()),
    );
    let (fork2_id, f2) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork1_id,
        Some(f1.clone()),
    );
    let before_ids: Vec<MessageId> = storage
        .thread_history(&fork2_id)
        .unwrap()
        .into_iter()
        .map(|message| message.id)
        .collect();
    assert_eq!(before_ids.len(), 3);
    storage.shutdown().unwrap();

    // Reverse global seq order to S1, F2, F1 (child before parent); rebuild
    // must still apply S1 -> F1 -> F2 by parent chain.
    {
        let conn = raw_connection(&dir.db_path());
        reorder_segment_event_seqs(&conn, &[s1.clone(), f2.clone(), f1.clone()]);
    }
    let mut storage = open_manual(&dir.db_path(), 16);
    storage.rebuild_projections().unwrap();
    storage.validate_history_graph().unwrap();
    let after_ids: Vec<MessageId> = storage
        .thread_history(&fork2_id)
        .unwrap()
        .into_iter()
        .map(|message| message.id)
        .collect();
    assert_eq!(after_ids, before_ids);
    let graph = storage.load_history_graph().unwrap();
    assert_eq!(graph.segments.len(), 3);
    storage.shutdown().unwrap();

    // Missing intermediate fork1 segment -> fail closed.
    {
        let conn = raw_connection(&dir.db_path());
        delete_segment_both(&conn, &f1);
    }
    let storage = open_manual(&dir.db_path(), 16);
    assert!(matches!(
        storage.load_history_graph().unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
    assert!(matches!(
        storage.thread_history(&fork2_id).unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
    assert!(matches!(
        storage.rebuild_projections().unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
}

#[test]
fn scenario_10_source_tombstone_keeps_fork_prefix_readable() {
    // INV-HIST-3, INV-PERS-6: source delete tombstone does not remove append-only
    // prefix rows; fork remains readable and valid after source tombstone.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (u0, first) = user_message_payloads(&ids, &mut clock, &source_id, "source-prefix", true);
    let mut source_head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let (fork_id, fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(source_head.clone()),
    );
    // Delete/tombstone source after fork.
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        &mut source_head,
        vec![thread_delete_payload("done")],
    );
    assert_eq!(
        storage.get_thread(&source_id).unwrap().unwrap().status,
        ThreadStatus::Deleted
    );
    let fork_history = storage.thread_history(&fork_id).unwrap();
    assert_eq!(fork_history.len(), 2);
    assert_eq!(fork_history[0].id, u0);
    assert_eq!(
        fork_history[0].content[0].text_content(),
        Some("source-prefix")
    );
    // Source own history remains readable after tombstone.
    assert_eq!(storage.thread_history(&source_id).unwrap().len(), 1);
    // Fork can still append own tail after source tombstone.
    let mut fork_head = fork_head;
    let (uf, payloads) = user_message_payloads(&ids, &mut clock, &fork_id, "fork-tail", false);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        payloads,
    );
    assert_eq!(storage.thread_history(&fork_id).unwrap().len(), 3);
    assert_eq!(storage.thread_history(&fork_id).unwrap()[2].id, uf);
    storage.validate_history_graph().unwrap();
    storage.shutdown().unwrap();
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.thread_history(&fork_id).unwrap().len(), 3);
    reopened.validate_history_graph().unwrap();
}

#[test]
fn scenario_11_fork_delete_tombstone_before_and_after_persist() {
    // INV-HIST-3, INV-HIST-5: delete tail is O(1) rows; lost tombstone restores
    // Active, persisted tombstone is read-only and keeps shared prefix unchanged.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(&ids, &mut clock, &source_id, "prefix", true);
    let source_head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, first);
    let (fork_id, fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(source_head),
    );
    let history_before = storage.thread_history(&fork_id).unwrap();
    let counts_before = storage.counts().unwrap();

    let delete_seg = ids.next_segment_id();
    let delete_batch = thread_batch(
        &bot_id,
        &fork_id,
        delete_seg.clone(),
        Some(fork_head.clone()),
        vec![thread_delete_payload("fork-done")],
        &mut clock,
    );
    storage.enqueue_thread(delete_batch.clone()).unwrap();
    drop(storage); // crash before tombstone persisted
    let mut storage = open_manual(&dir.db_path(), 16);
    assert_eq!(
        storage.get_thread(&fork_id).unwrap().unwrap().status,
        ThreadStatus::Active
    );
    assert_eq!(storage.thread_history(&fork_id).unwrap(), history_before);
    assert_eq!(storage.counts().unwrap(), counts_before);

    // Persist delete tail now.
    enqueue_and_flush(&storage, delete_batch);
    assert_eq!(
        storage.get_thread(&fork_id).unwrap().unwrap().status,
        ThreadStatus::Deleted
    );
    assert_eq!(storage.thread_history(&fork_id).unwrap(), history_before);
    let counts_after = storage.counts().unwrap();
    assert_eq!(counts_after.event_log - counts_before.event_log, 1);
    assert_eq!(
        counts_after.history_segments - counts_before.history_segments,
        1
    );
    assert_eq!(counts_after.messages, counts_before.messages);
    assert_eq!(counts_after.thread_history, counts_before.thread_history);
    assert_eq!(counts_after.inbox_items, counts_before.inbox_items);
    assert_eq!(counts_after.tool_calls, counts_before.tool_calls);
    assert_eq!(
        storage.get_thread(&source_id).unwrap().unwrap().status,
        ThreadStatus::Active
    );
    storage.validate_history_graph().unwrap();
    storage.shutdown().unwrap();
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(
        reopened.get_thread(&fork_id).unwrap().unwrap().status,
        ThreadStatus::Deleted
    );
    assert_eq!(reopened.thread_history(&fork_id).unwrap(), history_before);
    reopened.validate_history_graph().unwrap();
}

#[test]
fn scenario_12_ephemeral_zero_rows_after_crash_and_restart() {
    // INV-PERS-9, INV-HIST-5: storage never writes rows for an ephemeral thread
    // that is never given durable batches; restart cannot recover it.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let ephemeral = ids.next_thread_id();
    let before = storage.counts().unwrap();
    let volatile = ThreadEventBatch::new_volatile(
        ephemeral.clone(),
        vec![EventEnvelope::for_thread(
            bot_id.clone(),
            ephemeral.clone(),
            clock.next(),
            EventPayload::TurnStarted(TurnStartedPayload {
                turn_id: ids.next_turn_id(),
                trigger_message_id: ids.next_message_id(),
                reply_message_id: ids.next_message_id(),
            }),
        )],
    )
    .unwrap();
    assert_eq!(
        storage.enqueue_thread(volatile).unwrap_err(),
        StorageError::VolatileBatchNotPersisted
    );
    drop(storage);
    let reopened = open_manual(&dir.db_path(), 16);
    assert_eq!(reopened.counts().unwrap(), before);
    assert!(reopened.get_thread(&ephemeral).unwrap().is_none());
    assert!(reopened.thread_history(&ephemeral).is_err());
}

#[test]
fn scenario_13_rebuild_complete_idempotent_and_missing_content_fails_closed() {
    // INV-PERS-4, INV-PERS-6, INV-HIST-1: rebuild reproduces identical segments
    // and projections from event_log only; corrupt logs fail closed.
    let dir = TempDir::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (u0, mut first_payloads) =
        user_message_payloads(&ids, &mut clock, &source_id, "hello", true);
    let turn0 = ids.next_turn_id();
    let reply0 = ids.next_message_id();
    first_payloads.extend(model_reply_payloads(
        &ids, &mut clock, &source_id, &u0, &turn0, &reply0, "world", true,
    ));
    let head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        first_payloads,
    );
    let (fork_id, mut fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(head.clone()),
    );
    let (uf, payloads) = user_message_payloads(&ids, &mut clock, &fork_id, "fork-user", false);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        payloads,
    );
    let _ = head;
    let counts_before = storage.counts().unwrap();
    let source_history_before = storage.thread_history(&source_id).unwrap();
    let fork_history_before = storage.thread_history(&fork_id).unwrap();
    let projections_before = storage.message_projections(&fork_id).unwrap();
    assert_eq!(fork_history_before.last().unwrap().id, uf);
    let report = storage.rebuild_projections().unwrap();
    assert_eq!(report.events_replayed, counts_before.event_log);
    assert_eq!(report.segments_rebuilt, counts_before.history_segments);
    assert_eq!(storage.counts().unwrap(), counts_before);
    assert_eq!(
        storage.thread_history(&source_id).unwrap(),
        source_history_before
    );
    assert_eq!(
        storage.thread_history(&fork_id).unwrap(),
        fork_history_before
    );
    assert_eq!(
        storage.message_projections(&fork_id).unwrap(),
        projections_before
    );
    // Second rebuild is idempotent.
    let report2 = storage.rebuild_projections().unwrap();
    assert_eq!(report2, report);
    assert_eq!(storage.counts().unwrap(), counts_before);
    storage.shutdown().unwrap();

    // Corrupt: drop source segment event rows; rebuild must fail closed and keep
    // derived rows unchanged via transaction rollback.
    {
        let conn = raw_connection(&dir.db_path());
        delete_segment_events(&conn, &source_segment_from_graph(&dir.db_path(), &fork_id));
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.rebuild_projections().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert_eq!(storage.counts().unwrap().messages, counts_before.messages);
    assert!(matches!(
        storage.load_history_graph().unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
}

fn source_segment_from_graph(path: &std::path::Path, fork_id: &ThreadId) -> SegmentId {
    let conn = Connection::open(path).unwrap();
    let raw: String = conn
        .query_row(
            "SELECT prefix_head_segment_id FROM forks WHERE thread_id = ?1",
            rusqlite::params![fork_id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    SegmentId::parse(raw).unwrap()
}

#[test]
fn scenario_14_pure_volatile_batch_never_persists_or_advances_head() {
    // INV-DOM-2, INV-DOM-3, INV-PERS-2: pure volatile batches are rejected by
    // storage; no segment, event_log row, or head advancement occurs.
    let storage = open_manual_memory(8);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let (u0, payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "durable", true);
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, payloads);
    let counts_before = storage.counts().unwrap();
    let head_before = storage
        .get_thread(&thread_id)
        .unwrap()
        .unwrap()
        .head_segment_id;
    let volatile = ThreadEventBatch::new_volatile(
        thread_id.clone(),
        vec![EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            clock.next(),
            EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                turn_id: ids.next_turn_id(),
                reply_message_id: u0,
                block_index: 0,
                delta: "stream".to_owned(),
            }),
        )],
    )
    .unwrap();
    assert_eq!(
        storage.enqueue_thread(volatile).unwrap_err(),
        StorageError::VolatileBatchNotPersisted
    );
    storage.flush().unwrap();
    assert_eq!(storage.counts().unwrap(), counts_before);
    assert_eq!(
        storage
            .get_thread(&thread_id)
            .unwrap()
            .unwrap()
            .head_segment_id,
        head_before
    );
    let (_, next_payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "next", true);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        next_payloads,
    );
    assert_eq!(storage.thread_history(&thread_id).unwrap().len(), 2);
}
