//! Zero-copy fork cost matrix and segment-chain query baseline counters.
//!
//! Covers INV-HIST-5, INV-HIST-1, INV-PERS-5, INV-PERS-4.

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;

fn source_turn_payloads(
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
    thread_id: &ThreadId,
    label: &str,
) -> Vec<EventPayload> {
    let (user, mut payloads) = user_message_payloads(ids, clock, thread_id, label, true);
    let turn = ids.next_turn_id();
    let reply = ids.next_message_id();
    payloads.extend(model_reply_payloads(
        ids, clock, thread_id, &user, &turn, &reply, "reply", false,
    ));
    let call = ids.next_tool_call_id();
    payloads.push(EventPayload::ToolCallStarted(ToolCallStartedPayload {
        call_id: call.clone(),
        turn_id: turn.clone(),
        reply_message_id: reply.clone(),
        provider_call_id: None,
        tool_name: "shell".to_owned(),
        input: JsonValue::Null,
        idempotency_key: format!("idem-{label}"),
        attempt: 1,
    }));
    payloads.push(EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
        call_id: call.clone(),
        status: ToolCompletedStatus::Ok,
        result: Some(JsonValue::String("ok".to_owned())),
        error: None,
        duration_ms: 0,
    }));
    payloads.push(tool_result_message_payload(
        ids, clock, thread_id, &call, "shell", false,
    ));
    payloads.push(EventPayload::StepCheckpointed(StepCheckpointedPayload {
        turn_id: turn,
        reply_message_id: reply,
        consumed_message_ids: vec![user],
    }));
    payloads
}

fn assert_fork_delta(before: &StorageCounts, after: &StorageCounts) {
    let delta = row_delta(before, after);
    assert_eq!(delta.event_log, 4, "fork init writes only its own 4 events");
    assert_eq!(delta.history_segments, 1);
    assert_eq!(delta.forks, 1);
    assert_eq!(delta.threads, 1);
    assert_eq!(
        delta.messages, 1,
        "only fork hint message, zero prefix copy"
    );
    assert_eq!(delta.thread_history, 1);
    assert_eq!(delta.inbox_items, 0);
    assert_eq!(delta.turns, 0, "no prefix or copied turns");
    assert_eq!(delta.tool_calls, 0, "no prefix or copied tool calls");
    assert_eq!(delta.background_jobs, 0);
    assert_eq!(delta.model_requests, 0);
    assert_eq!(delta.model_responses, 0);
    assert_eq!(delta.checkpoints, 0);
    assert_eq!(delta.wake_signals, 0);
    assert_eq!(total_rows(&delta), 9, "constant 9 rows per fork init");
}

#[test]
fn inv_hist_5_linear_cost_t100_500_1000_constant_rows_per_fork() {
    for turns in [100usize, 500, 1000] {
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let mut clock = Clock::new();
        let storage = open_manual_memory(4096);
        let bot_id = setup_bot(&storage, &ids, &mut clock);
        let source_id = ids.next_thread_id();
        let mut source_head: Option<SegmentId> = None;
        let mut total_fork_delta = StorageCounts::default();
        for turn in 0..turns {
            let mut payloads =
                source_turn_payloads(&ids, &mut clock, &source_id, &format!("turn-{turn}"));
            if turn == 0 {
                payloads.insert(
                    0,
                    EventPayload::ThreadCreated(ThreadCreatedPayload {
                        title: Some("source".to_owned()),
                        parent_thread_id: None,
                        priority: 128,

                        origin: agos_domain::ThreadOrigin::User,
                        created_by_plugin: None,
                    }),
                );
                let seg = ids.next_segment_id();
                enqueue_and_flush(
                    &storage,
                    thread_batch(&bot_id, &source_id, seg.clone(), None, payloads, &mut clock),
                );
                source_head = Some(seg);
            } else {
                let mut head = source_head.take().unwrap();
                append_thread_payloads(
                    &storage, &ids, &mut clock, &bot_id, &source_id, &mut head, payloads,
                );
                source_head = Some(head);
            }
            let measure = turns == 100 || turn == 0 || turn + 1 == turns || turn % 100 == 0;
            let before = if measure {
                Some(storage.counts().unwrap())
            } else {
                None
            };
            let (_fork_id, _fork_head) = fork_init_simple(
                &storage,
                &ids,
                &mut clock,
                &bot_id,
                &source_id,
                source_head.clone(),
            );
            if let Some(before) = before {
                let after = storage.counts().unwrap();
                assert_fork_delta(&before, &after);
                let delta = row_delta(&before, &after);
                total_fork_delta.event_log += delta.event_log;
                total_fork_delta.history_segments += delta.history_segments;
                total_fork_delta.forks += delta.forks;
                total_fork_delta.threads += delta.threads;
                total_fork_delta.messages += delta.messages;
                total_fork_delta.thread_history += delta.thread_history;
            }
        }
        let t = turns as u64;
        let counts = storage.counts().unwrap();
        // Cumulative rows are strictly O(T): no prefix events/messages/tools copied.
        assert_eq!(counts.event_log, 2 + 9 * t + 4 * t);
        assert_eq!(counts.history_segments, 2 * t);
        assert_eq!(counts.threads, 1 + t);
        assert_eq!(counts.forks, t);
        assert_eq!(counts.messages, 3 * t + t);
        assert_eq!(counts.thread_history, 4 * t);
        assert_eq!(counts.inbox_items, 0);
        assert_eq!(counts.wake_signals, t);
        assert_eq!(counts.turns, t);
        assert_eq!(counts.model_requests, t);
        assert_eq!(counts.model_responses, t);
        assert_eq!(counts.checkpoints, t);
        assert_eq!(counts.tool_calls, t);
        if turns == 100 {
            assert_eq!(total_fork_delta.event_log, 4 * t);
            assert_eq!(total_fork_delta.forks, t);
            assert_eq!(total_rows(&total_fork_delta), 9 * t);
        } else {
            assert!(total_fork_delta.forks > 0);
        }

        // Shared segment graph stores each unique segment/event once: sum of DTO
        // events equals all durable event_log rows minus the bot event row.
        let graph = storage.load_history_graph().unwrap();
        assert_eq!(graph.segments.len() as u64, counts.history_segments);
        let graph_events: usize = graph.segments.iter().map(|s| s.events.len()).sum();
        assert_eq!(graph_events as u64, counts.event_log - 1);
        if turns == 100 {
            let last_fork = storage
                .list_forks()
                .unwrap()
                .last()
                .unwrap()
                .thread_id
                .clone();
            let history = storage.thread_history(&last_fork).unwrap();
            assert_eq!(history.len(), 3 * turns + 1);
            assert!(history.iter().all(|m| m.thread_id == last_fork));
        }
        storage.validate_history_graph().unwrap();
    }
}

#[test]
fn inv_hist_5_fork_of_fork_cost_and_s7_chain_query_baseline_counts() {
    // T=100 source turns each producing a durable fork1 from source and fork2
    // from fork1. Every fork adds a constant 9 rows and zero prefix rows.
    // S7 baseline counters recorded here (deterministic counts, no wall time):
    // segments=3T, events=1+9T+8T, fork2 chain depth=T+2, fork2 messages=3T+2.
    let turns = 100usize;
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let storage = open_manual_memory(4096);
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let mut source_head: Option<SegmentId> = None;
    let mut last_fork2 = None;
    for turn in 0..turns {
        let mut payloads =
            source_turn_payloads(&ids, &mut clock, &source_id, &format!("turn-{turn}"));
        if turn == 0 {
            payloads.insert(
                0,
                EventPayload::ThreadCreated(ThreadCreatedPayload {
                    title: Some("source".to_owned()),
                    parent_thread_id: None,
                    priority: 128,

                    origin: agos_domain::ThreadOrigin::User,
                    created_by_plugin: None,
                }),
            );
            let seg = ids.next_segment_id();
            enqueue_and_flush(
                &storage,
                thread_batch(&bot_id, &source_id, seg.clone(), None, payloads, &mut clock),
            );
            source_head = Some(seg);
        } else {
            let mut head = source_head.take().unwrap();
            append_thread_payloads(
                &storage, &ids, &mut clock, &bot_id, &source_id, &mut head, payloads,
            );
            source_head = Some(head);
        }
        let before = storage.counts().unwrap();
        let (fork1_id, fork1_head) = fork_init_simple(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &source_id,
            source_head.clone(),
        );
        let after = storage.counts().unwrap();
        assert_fork_delta(&before, &after);
        let before2 = storage.counts().unwrap();
        let (fork2_id, fork2_head) = fork_init_simple(
            &storage,
            &ids,
            &mut clock,
            &bot_id,
            &fork1_id,
            Some(fork1_head),
        );
        let after2 = storage.counts().unwrap();
        assert_fork_delta(&before2, &after2);
        last_fork2 = Some((fork2_id, fork2_head));
    }
    let t = turns as u64;
    let counts = storage.counts().unwrap();
    assert_eq!(counts.event_log, 2 + 9 * t + 8 * t);
    assert_eq!(counts.history_segments, 3 * t);
    assert_eq!(counts.threads, 1 + 2 * t);
    assert_eq!(counts.forks, 2 * t);
    assert_eq!(counts.messages, 3 * t + 2 * t);
    assert_eq!(counts.thread_history, 5 * t);
    assert_eq!(counts.tool_calls, t);
    let _ = source_head;

    let (fork2_id, fork2_head) = last_fork2.unwrap();
    let graph = storage.load_history_graph().unwrap();
    assert_eq!(graph.segments.len() as u64, counts.history_segments);
    let graph_events: usize = graph.segments.iter().map(|s| s.events.len()).sum();
    assert_eq!(graph_events as u64, counts.event_log - 1);
    let by_id: std::collections::HashMap<SegmentId, &HistorySegmentDto> = graph
        .segments
        .iter()
        .map(|segment| (segment.segment_id.clone(), segment))
        .collect();
    let mut depth = 0usize;
    let mut segment_walk = Some(fork2_head);
    while let Some(segment_id) = segment_walk {
        let segment = by_id.get(&segment_id).expect("segment in graph");
        depth += 1;
        segment_walk = segment.parent_segment_id.clone();
    }
    assert_eq!(depth, turns + 2);
    let history = storage.thread_history(&fork2_id).unwrap();
    assert_eq!(history.len(), 3 * turns + 2);
    assert!(history.iter().all(|message| message.thread_id == fork2_id));
}
