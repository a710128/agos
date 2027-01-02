#![allow(missing_docs)]

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use support::*;

fn response_step(text: &str) -> MockStep {
    MockStep::new(MockOutcome::response(
        [text.to_string()],
        FinishReason::Stop,
    ))
}

fn make_root_with_hooks(
    host: &Arc<TestHost>,
    driver: Arc<dyn ModelDriver>,
    hooks: ThreadHooks,
) -> Arc<Thread> {
    make_root_thread(host, driver, hooks)
}

fn full_fingerprint(messages: Vec<Message>) -> String {
    assemble_full_input(messages, Vec::new(), ModelOptions::new()).fingerprint()
}

fn synth_message(
    ids: &DeterministicIdGenerator,
    thread_id: &ThreadId,
    text: &str,
    source: MessageSource,
    created_at: Timestamp,
) -> Message {
    Message::new(
        ids.next_message_id(),
        thread_id.clone(),
        source,
        vec![ContentBlock::text(text, Provenance::System)],
        true,
        format!("dedup-{text}"),
        created_at,
    )
}

fn append_segment(
    parent: Option<Arc<HistorySegment>>,
    ids: &DeterministicIdGenerator,
    owner: &ThreadId,
    events: Vec<EventEnvelope>,
    messages: Vec<Message>,
) -> Arc<HistorySegment> {
    let segment_id = ids.next_segment_id();
    match parent {
        Some(parent) => {
            HistorySegment::append_child(&parent, segment_id, owner.clone(), events, messages)
        }
        None => Arc::new(HistorySegment::new(
            segment_id,
            owner.clone(),
            None,
            events,
            messages,
        )),
    }
}

fn synth_point(source: ThreadId, bot: BotId, head: Option<Arc<HistorySegment>>) -> ForkPoint {
    ForkPoint {
        source,
        bot,
        head,
        open_tools: Vec::new(),
        open_turns: Vec::new(),
        active_jobs: Vec::new(),
        source_base_priority: 128,
        bot_base_priority: 128,
        core_state: Default::default(),
        core_ledger: Vec::new(),
    }
}

#[test]
fn inv_hist_4_prefix_fingerprint_and_source_append_isolation() {
    // INV-HIST-4: shared prefix projection matches source byte-for-byte;
    // appends after fork only affect the appended tail.
    let source_driver = RecordingDriver::new(MockScript::new(vec![
        response_step("source-one"),
        response_step("source-two"),
    ]));
    let host = TestHost::new(Arc::clone(&source_driver) as Arc<dyn ModelDriver>);
    let (source_observer, source_settled) = settled_observer();
    let source_hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&source_observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let source = make_root_with_hooks(
        &host,
        Arc::clone(&source_driver) as Arc<dyn ModelDriver>,
        source_hooks,
    );
    let item = make_item(&host, "source-one", Delivery::Steer, true);
    source.enqueue_inbox_sync(item).expect("enqueue source");
    let _ = recv_timeout(&source_settled, 5000).expect("source settled");

    let source_head = source.chain_head().unwrap();
    let source_messages = source.logical_messages();
    let source_events = all_events(&source);
    let source_fingerprint = full_fingerprint(source_messages.clone());

    let point = source.capture_fork_point_via_lane();
    assert!(Arc::ptr_eq(point.head.as_ref().unwrap(), &source_head));
    let head_strong_before_fork = Arc::strong_count(&source_head);

    let fork_driver = RecordingDriver::new(MockScript::new(vec![]));
    let fork_env = ThreadEnv::new(
        host.clone(),
        Arc::clone(&fork_driver) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, ForkOptions::default(), fork_env).expect("fork");
    let fork_head = fork.chain_head().unwrap();
    assert_eq!(Arc::strong_count(&source_head), head_strong_before_fork);
    assert_ne!(fork_head.id, source_head.id);
    assert_eq!(fork_head.owner_thread_id, *fork.id());
    let fork_parent = fork_head.parent.as_ref().unwrap();
    assert!(Arc::ptr_eq(fork_parent, &source_head));
    assert!(Arc::ptr_eq(&fork_parent.events, &source_head.events));
    assert!(Arc::ptr_eq(&fork_parent.messages, &source_head.messages));
    // Init segment has created/forked, its own ForkHint delivery, and the
    // core ForkInit ledger record, with no prefix events/messages.
    assert_eq!(fork_head.events.len(), 4);
    assert_eq!(fork_head.messages.len(), 1);
    assert!(matches!(
        fork_head.events[0].payload,
        EventPayload::ThreadCreated(_)
    ));
    assert!(matches!(
        fork_head.events[1].payload,
        EventPayload::ThreadForked(_)
    ));
    assert!(matches!(
        &fork_head.events[2].payload,
        EventPayload::InboxDelivered(p) if p.message.content.iter().any(|block| matches!(
            block,
            ContentBlock::Special(special) if special.kind == SpecialKind::ForkHint
        ))
    ));
    // Prefix fingerprint is byte-identical and thread_id view does not alter it.
    let fork_messages = fork.logical_messages();
    assert_eq!(fork_messages.len(), source_messages.len() + 1);
    assert_eq!(
        full_fingerprint(fork_messages[..source_messages.len()].to_vec()),
        source_fingerprint
    );
    // Prefix identity: fork view thread ids are remapped lazily as view, stored remains source.
    assert_eq!(
        fork_parent
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        source_head
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>()
    );
    assert!(fork_messages.iter().all(|m| m.thread_id == *fork.id()));
    assert!(
        fork_parent
            .messages
            .iter()
            .all(|m| m.thread_id == *source.id())
    );
    // Fork active ledger is empty.
    assert_eq!(fork.active_tool_count(), 0);
    assert_eq!(fork.active_job_count(), 0);
    assert_eq!(fork.open_turn_count(), 0);
    assert!(fork.pending_inbox().is_empty());

    // Source appends a new root turn after fork: old segments untouched, fork prefix isolated.
    let source_head_events_len = source_head.events.len();
    let source_head_messages_len = source_head.messages.len();
    let second = make_item(&host, "source-two", Delivery::Steer, true);
    source
        .enqueue_inbox_sync(second)
        .expect("enqueue source two");
    let _ = recv_timeout(&source_settled, 5000).expect("source second settled");
    let new_source_head = source.chain_head().unwrap();
    assert!(!Arc::ptr_eq(&new_source_head, &source_head));
    assert!(!Arc::ptr_eq(&new_source_head, &fork_head));
    assert!(source_head.events.len() == source_head_events_len);
    assert!(source_head.messages.len() == source_head_messages_len);
    assert!(source_events.len() < all_events(&source).len());
    assert_eq!(fork.logical_messages(), fork_messages);
    assert_eq!(
        full_fingerprint(fork_messages[..source_messages.len()].to_vec()),
        source_fingerprint
    );
    assert!(Arc::ptr_eq(
        fork.chain_head().unwrap().parent.as_ref().unwrap(),
        &source_head
    ));
    // Tombstone of source keeps durable fork prefix readable (INV-HIST-3).
    source.delete(Some("tombstone".to_owned()));
    let _ = source.capture_fork_point_via_lane();
    assert_eq!(source.lifecycle_state(), LifecycleState::Deleted);
    assert_eq!(fork.logical_messages(), fork_messages);
    assert_eq!(
        full_fingerprint(fork_messages[..source_messages.len()].to_vec()),
        source_fingerprint
    );
}

#[test]
fn inv_hist_5_inv_hist_6_fork_cleanup_hint_and_active_ledger() {
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_123);
    let prefix_messages = vec![
        synth_message(&ids, &source, "prefix-one", MessageSource::User, now),
        synth_message(&ids, &source, "prefix-two", MessageSource::Model, now),
    ];
    let prefix_events = vec![EventEnvelope::for_thread(
        bot.clone(),
        source.clone(),
        now,
        EventPayload::MessageAppended(prefix_messages[0].clone()),
    )];
    let prefix = append_segment(None, &ids, &source, prefix_events, prefix_messages.clone());
    let prefix_id = prefix.id.clone();

    let call_id_a = ids.next_tool_call_id();
    let call_id_b = ids.next_tool_call_id();
    let turn_requested = ids.next_turn_id();
    let turn_responded = ids.next_turn_id();
    let trigger = ids.next_message_id();
    let reply_a = ids.next_message_id();
    let reply_b = ids.next_message_id();
    let active_job_call = ids.next_tool_call_id();
    let job = JobSnapshot {
        job_id: active_job_call.clone(),
        call_id: active_job_call.clone(),
        tool_name: "bg".to_owned(),
        job_type: JobType::Shell,
        status: JobStatus::Running,
        child_thread_id: None,
    };
    let point = ForkPoint {
        source: source.clone(),
        bot: bot.clone(),
        head: Some(Arc::clone(&prefix)),
        open_tools: vec![
            OpenToolSnapshot {
                call_id: call_id_a.clone(),
                turn_id: turn_responded.clone(),
                reply_message_id: reply_a.clone(),
                provider_call_id: Some("p-a".to_owned()),
                tool_name: "tool_a".to_owned(),
                input: json_object("a"),
                idempotency_key: call_id_a.as_str().to_owned(),
                attempt: 1,
            },
            OpenToolSnapshot {
                call_id: call_id_b.clone(),
                turn_id: turn_responded.clone(),
                reply_message_id: reply_a.clone(),
                provider_call_id: None,
                tool_name: "tool_b".to_owned(),
                input: json_object("b"),
                idempotency_key: call_id_b.as_str().to_owned(),
                attempt: 1,
            },
        ],
        open_turns: vec![
            OpenTurnSnapshot {
                turn_id: turn_requested.clone(),
                trigger_message_id: trigger.clone(),
                reply_message_id: reply_b.clone(),
                state: OpenTurnState::Requested,
            },
            OpenTurnSnapshot {
                turn_id: turn_responded.clone(),
                trigger_message_id: trigger.clone(),
                reply_message_id: reply_a.clone(),
                state: OpenTurnState::RespondedUncheckpointed {
                    consumed_message_ids: vec![trigger.clone()],
                },
            },
        ],
        active_jobs: vec![job.clone()],
        source_base_priority: 20,
        bot_base_priority: 128,
        core_state: Default::default(),
        core_ledger: Vec::new(),
    };
    let opts = ForkOptions {
        ownership: Ownership::SourceSubthread,
        priority: PriorityPolicy::Fixed(10),
        task_tag: Some(TaskTag::new("task-tag")),
        hint: Some(HintSpec::new("do task")),
        ..ForkOptions::default()
    };
    let fork_env = ThreadEnv::new(
        host.clone(),
        Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, opts, fork_env).expect("fork");
    // Priority resolution: subthread cannot outrank source (numeric >= source base).
    assert_eq!(fork.base_priority(), 20);

    let head = fork.chain_head().unwrap();
    assert_eq!(head.owner_thread_id, *fork.id());
    let parent = head.parent.as_ref().unwrap();
    assert!(Arc::ptr_eq(parent, &prefix));
    assert_eq!(head.events.len(), 11);
    assert_eq!(head.messages.len(), 4);
    // Order: created -> forked -> cleanup -> ForkHint -> UnfinishedToolCalls.
    assert!(
        matches!(head.events[0].payload, EventPayload::ThreadCreated(ref p)
        if p.parent_thread_id.as_ref() == Some(&source) && p.priority == 20)
    );
    assert!(
        matches!(head.events[1].payload, EventPayload::ThreadForked(ref p)
        if p.source_thread_id == source
            && p.prefix_head_segment_id.as_ref() == Some(&prefix_id)
            && p.referenced_active_jobs == vec![job.clone()])
    );
    assert!(
        matches!(&head.events[2].payload, EventPayload::ToolCallFailed(p)
        if p.call_id == call_id_a && p.error.agos_code.as_deref() == Some("cancelled"))
    );
    assert!(matches!(
        head.events[3].payload,
        EventPayload::MessageAppended(_)
    ));
    assert!(
        matches!(&head.events[4].payload, EventPayload::ToolCallFailed(p)
        if p.call_id == call_id_b)
    );
    assert!(matches!(
        head.events[5].payload,
        EventPayload::MessageAppended(_)
    ));
    assert!(
        matches!(&head.events[6].payload, EventPayload::ModelFailed(p)
        if p.turn_id == turn_requested && p.error.agos_code.as_deref() == Some("cancelled"))
    );
    assert!(
        matches!(&head.events[7].payload, EventPayload::StepCheckpointed(p)
        if p.turn_id == turn_responded && p.consumed_message_ids == vec![trigger.clone()])
    );
    assert!(
        matches!(&head.events[8].payload, EventPayload::InboxDelivered(p)
        if p.message.item_type == Some(ItemType::Synthetic) && !p.message.wake
            && p.message.content.iter().any(|block| matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::ForkHint
            )))
    );
    assert!(
        matches!(&head.events[9].payload, EventPayload::MessageAppended(message)
        if message.content.iter().any(|block| matches!(
            block,
            ContentBlock::Special(special) if special.kind == SpecialKind::UnfinishedToolCalls
        )))
    );

    let own_messages = &head.messages;
    assert_eq!(own_messages.len(), 4);
    for (message, call_id) in [
        (&own_messages[0], &call_id_a),
        (&own_messages[1], &call_id_b),
    ] {
        assert_eq!(
            message.source,
            MessageSource::Tool {
                name: if call_id == &call_id_a {
                    "tool_a".to_owned()
                } else {
                    "tool_b".to_owned()
                }
            }
        );
        assert!(!message.wake);
        assert_eq!(message.dedup_key, call_id.as_str());
        assert!(message.content.iter().any(|block| matches!(
            block,
            ContentBlock::ToolResult { is_error: true, call_id: id, .. } if id == call_id
        )));
    }
    let hint_message = &own_messages[2];
    assert_eq!(hint_message.item_type, Some(ItemType::Synthetic));
    assert_eq!(hint_message.source, MessageSource::System);
    assert!(!hint_message.wake);
    assert_eq!(hint_message.dedup_key, "fork_hint");
    match hint_message.content.as_slice() {
        [ContentBlock::Special(special)] => {
            assert_eq!(special.kind, SpecialKind::ForkHint);
            assert_eq!(special.marker, "<agos_forked>");
            match &special.payload {
                SpecialPayload::ForkHint(payload) => {
                    assert_eq!(payload.source_thread_id, source);
                    assert_eq!(payload.title.as_deref(), Some("do task"));
                    assert_eq!(payload.message, agos_model::FORK_HINT_MESSAGE);
                }
                other => panic!("unexpected ForkHint payload {other:?}"),
            }
        }
        other => panic!("expected ForkHint special block, got {other:?}"),
    }
    match own_messages[3].content.as_slice() {
        [ContentBlock::Special(special)] => {
            assert_eq!(special.kind, SpecialKind::UnfinishedToolCalls);
            match &special.payload {
                SpecialPayload::UnfinishedToolCalls(payload) => {
                    assert_eq!(payload.calls.len(), 2);
                    assert!(
                        payload
                            .calls
                            .iter()
                            .all(|call| call.reason == agos_model::UNFINISHED_TOOL_CALL_REASON)
                    );
                }
                other => panic!("unexpected UnfinishedToolCalls payload {other:?}"),
            }
        }
        other => panic!("expected UnfinishedToolCalls special block, got {other:?}"),
    }

    // INV-HIST-6: cleanup events do not populate active ledger; history-only turns tracked.
    assert_eq!(fork.active_tool_count(), 0);
    assert_eq!(fork.active_job_count(), 0);
    assert_eq!(fork.open_turn_count(), 0);
    assert!(fork.pending_inbox().is_empty());
    let history_only = fork.history_only_turns();
    assert!(history_only.contains(&turn_requested));
    assert!(history_only.contains(&turn_responded));
    // Own tail has terminal rows without started rows, preserved for history presentation.
    let own_history = {
        let events = fork.logical_history();
        events
            .iter_events()
            .filter(|event| event.thread_id.as_ref() == Some(fork.id()))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert!(
        own_history
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ToolCallFailed(_)))
    );
    assert!(
        !own_history
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ToolCallStarted(_)))
    );
    // Logical history contains prefix + cleanup + fork init blocks after; prefix unchanged.
    let logical = fork.logical_messages();
    assert_eq!(logical.len(), 6);
    assert_eq!(logical[0].id, prefix_messages[0].id);
    assert_eq!(logical[1].id, prefix_messages[1].id);
    assert_eq!(logical[2].id, own_messages[0].id);
    assert_eq!(
        full_fingerprint(prefix_messages.clone()),
        full_fingerprint(prefix_messages.clone())
    );
    // Detached ownership and LowFloor priority.
    let ids2 = DeterministicIdGenerator::new(1_600_000_000_000);
    let detached_point = ForkPoint {
        source: source.clone(),
        bot: bot.clone(),
        head: Some(Arc::clone(&prefix)),
        open_tools: Vec::new(),
        open_turns: Vec::new(),
        active_jobs: vec![job.clone()],
        source_base_priority: 20,
        bot_base_priority: 128,
        core_state: Default::default(),
        core_ledger: Vec::new(),
    };
    let detached_opts = ForkOptions {
        ownership: Ownership::BotRootDetached,
        priority: PriorityPolicy::LowFloor(200),
        ..ForkOptions::default()
    };
    let detached_env = ThreadEnv::new(
        host,
        Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
    );
    let detached =
        Thread::from_fork(detached_point, detached_opts, detached_env).expect("detached");
    assert_eq!(detached.base_priority(), 200);
    let detached_head = detached.chain_head().unwrap();
    assert!(
        matches!(detached_head.events[0].payload, EventPayload::ThreadCreated(ref p)
        if p.parent_thread_id.is_none() && p.priority == 200)
    );
    assert_eq!(detached.active_job_count(), 0);
    let _ = ids2;
}

#[test]
fn inv_hist_5_fork_cost_is_constant_in_prefix_and_linear_in_active() {
    // INV-HIST-5: fork creation is O(1)+O(active), zero prefix events/messages,
    // and fork-of-fork captures the head without expanding the chain.
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    for total_segments in [100usize, 500, 1000] {
        let ids = DeterministicIdGenerator::new(1_600_000_000_000);
        let bot = ids.next_bot_id();
        let source = ids.next_thread_id();
        let now = Timestamp::from_unix_millis(1_700_000_000_000);
        let mut head: Option<Arc<HistorySegment>> = None;
        for index in 0..total_segments {
            let message = synth_message(
                &ids,
                &source,
                &format!("m{index}"),
                MessageSource::Model,
                now,
            );
            head = Some(append_segment(
                head,
                &ids,
                &source,
                vec![EventEnvelope::for_thread(
                    bot.clone(),
                    source.clone(),
                    now,
                    EventPayload::MessageAppended(message.clone()),
                )],
                vec![message],
            ));
        }
        let prefix_head = head.unwrap();
        let point = synth_point(source.clone(), bot.clone(), Some(Arc::clone(&prefix_head)));
        let env = ThreadEnv::new(
            host.clone(),
            Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
        );
        let fork = Thread::from_fork(point, ForkOptions::default(), env).expect("fork");
        let fork_head = fork.chain_head().unwrap();
        assert_eq!(fork_head.events.len(), 4);
        assert_eq!(fork_head.messages.len(), 1);
        assert!(Arc::ptr_eq(
            fork_head.parent.as_ref().unwrap(),
            &prefix_head
        ));
        assert_eq!(Arc::strong_count(&prefix_head), 2);
        // Fork-of-fork captures fork1 head without expanding the chain.
        let point2 = fork.capture_fork_point_via_lane();
        assert!(Arc::ptr_eq(point2.head.as_ref().unwrap(), &fork_head));
        let env2 = ThreadEnv::new(
            host.clone(),
            Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
        );
        let fork_of_fork = Thread::from_fork(point2, ForkOptions::default(), env2).expect("fork2");
        let fork2_head = fork_of_fork.chain_head().unwrap();
        assert_eq!(fork2_head.events.len(), 4);
        assert_eq!(fork2_head.messages.len(), 1);
        assert!(Arc::ptr_eq(fork2_head.parent.as_ref().unwrap(), &fork_head));
        assert!(Arc::ptr_eq(
            fork_head.parent.as_ref().unwrap(),
            &prefix_head
        ));
        // Chain node count: original T + fork1 init + fork2 init, not expanded.
        assert_eq!(
            fork_of_fork.logical_history().segments().len(),
            total_segments + 2
        );
    }
    // O(active) cleanup cost: each open tool adds exactly two events and one message.
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let prefix = append_segment(None, &ids, &source, Vec::new(), Vec::new());
    for active in [0usize, 3, 5] {
        let mut point = synth_point(source.clone(), bot.clone(), Some(Arc::clone(&prefix)));
        for index in 0..active {
            let call_id = ids.next_tool_call_id();
            point.open_tools.push(OpenToolSnapshot {
                call_id: call_id.clone(),
                turn_id: ids.next_turn_id(),
                reply_message_id: ids.next_message_id(),
                provider_call_id: None,
                tool_name: "t".to_owned(),
                input: json_object(&format!("{index}")),
                idempotency_key: call_id.as_str().to_owned(),
                attempt: 1,
            });
        }
        let env = ThreadEnv::new(
            host.clone(),
            Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
        );
        let fork = Thread::from_fork(point, ForkOptions::default(), env).expect("fork");
        let head = fork.chain_head().unwrap();
        let extra_init = usize::from(active > 0);
        assert_eq!(head.events.len(), 4 + active * 2 + extra_init);
        assert_eq!(head.messages.len(), 1 + active + extra_init);
        assert_eq!(fork.active_tool_count(), 0);
        assert_eq!(fork.active_job_count(), 0);
        assert_eq!(fork.pending_inbox().len(), 0);
    }
}

#[test]
fn inv_hist_6_hint_and_job_snapshot_do_not_leak_into_active_state() {
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let call_id = ids.next_tool_call_id();
    let job = JobSnapshot {
        job_id: call_id.clone(),
        call_id: call_id.clone(),
        tool_name: "bg".to_owned(),
        job_type: JobType::Subagent,
        status: JobStatus::Running,
        child_thread_id: Some(ids.next_thread_id()),
    };
    let point = ForkPoint {
        source: source.clone(),
        bot: bot.clone(),
        head: None,
        open_tools: Vec::new(),
        open_turns: Vec::new(),
        active_jobs: vec![job.clone()],
        source_base_priority: 128,
        bot_base_priority: 128,
        core_state: Default::default(),
        core_ledger: Vec::new(),
    };
    let opts = ForkOptions {
        hint: Some(HintSpec::new("instruction")),
        ..ForkOptions::default()
    };
    let env = ThreadEnv::new(
        host,
        Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, opts, env).expect("fork");
    assert_eq!(fork.active_job_count(), 0);
    assert_eq!(fork.pending_inbox().len(), 0);
    let events = all_events(&fork);
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadForked(payload) if payload.referenced_active_jobs == vec![job.clone()]
    )));
    assert!(!events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::JobStarted(_)
            | EventPayload::JobCompleted(_)
            | EventPayload::JobBackgrounded(_)
    )));
    // Hint is delivered once in init and inbox remains empty.
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.payload, EventPayload::InboxDelivered(_)))
            .count(),
        1
    );
}

#[test]
fn inv_thr_8_external_fork_roundtrips_source_lane_and_rejects_reentrant_call() {
    // INV-THR-8: external fork captures via source lane; lane-internal spawn is reentrant.
    struct ReentrantProbe {
        host: Arc<TestHost>,
        result: Mutex<Option<Result<ThreadId, HostError>>>,
    }
    impl PreResponseGate for ReentrantProbe {
        fn prepare_turn(&self, ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            let spec = TaskSpec {
                bot_id: ctx.bot_id.clone(),
                title: "inner".to_owned(),
                origin: TaskOrigin::ForkFrom {
                    source: ctx.thread_id.clone(),
                },
                options: ForkOptions::default(),
            };
            let result = HookHost::spawn_task_thread(&*self.host, spec);
            *self.result.lock().unwrap() = Some(result);
            GateDecision::Proceed
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("ok")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let probe = Arc::new(ReentrantProbe {
        host: Arc::clone(&host),
        result: Mutex::new(None),
    });
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        pre_response_gates: vec![Arc::clone(&probe) as Arc<dyn PreResponseGate>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let source = make_root_with_hooks(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "go", Delivery::Steer, true);
    source.enqueue_inbox_sync(item).expect("enqueue");
    let _ = recv_timeout(&settled_rx, 5000).expect("source settled");
    assert_eq!(
        probe.result.lock().unwrap().clone(),
        Some(Err(HostError::Reentrant))
    );

    // External call captures via source lane and creates a titled fork.
    let spec = TaskSpec {
        bot_id: source.bot_id().clone(),
        title: "external-child".to_owned(),
        origin: TaskOrigin::ForkFrom {
            source: source.id().clone(),
        },
        options: ForkOptions::default(),
    };
    let child_id = HookHost::spawn_task_thread(&*host, spec).expect("external fork");
    let child = host.get_thread(&child_id).expect("child registered");
    assert_eq!(child.execution_phase(), ExecutionPhase::Idle);
    let child_head = child.chain_head().unwrap();
    let source_head = source.chain_head().unwrap();
    assert!(Arc::ptr_eq(
        child_head.parent.as_ref().unwrap(),
        &source_head
    ));
    assert!(all_events(&child).iter().any(|event| matches!(
        &event.payload,
        EventPayload::ThreadCreated(payload)
            if payload.title.as_deref() == Some("external-child")
                && payload.parent_thread_id.as_ref() == Some(source.id())
    )));
}

#[test]
fn inv_thr_3_fork_dedup_only_scans_own_tail() {
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("ok")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let source = make_root_with_hooks(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let mut item = make_item(&host, "prefix-input", Delivery::Steer, true);
    item.dedup_key = "prefix-dedup".to_owned();
    source.enqueue_inbox_sync(item).expect("enqueue");
    let _ = recv_timeout(&settled_rx, 5000).expect("settled");
    assert!(source.own_dedup_exists("prefix-dedup"));

    let point = source.capture_fork_point_via_lane();
    let fork_env = ThreadEnv::new(
        host.clone(),
        Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, ForkOptions::default(), fork_env).expect("fork");
    assert!(!fork.own_dedup_exists("prefix-dedup"));
    let mut own_item = make_item(&host, "own", Delivery::Steer, false);
    own_item.dedup_key = "own-dedup".to_owned();
    fork.enqueue_inbox_sync(own_item).expect("own enqueue");
    assert!(fork.own_dedup_exists("own-dedup"));
    assert!(!source.own_dedup_exists("own-dedup"));
}

#[test]
fn inv_hist_4_fork_prefix_fingerprint_with_cleanup_appends_only_tail() {
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let m1 = synth_message(&ids, &source, "p1", MessageSource::User, now);
    let m2 = synth_message(&ids, &source, "p2", MessageSource::Model, now);
    let prefix = append_segment(
        None,
        &ids,
        &source,
        Vec::new(),
        vec![m1.clone(), m2.clone()],
    );
    let prefix_fp = full_fingerprint(vec![m1.clone(), m2.clone()]);
    let call_id = ids.next_tool_call_id();
    let point = ForkPoint {
        source: source.clone(),
        bot: bot.clone(),
        head: Some(Arc::clone(&prefix)),
        open_tools: vec![OpenToolSnapshot {
            call_id: call_id.clone(),
            turn_id: ids.next_turn_id(),
            reply_message_id: ids.next_message_id(),
            provider_call_id: None,
            tool_name: "tool".to_owned(),
            input: json_object("x"),
            idempotency_key: call_id.as_str().to_owned(),
            attempt: 1,
        }],
        open_turns: Vec::new(),
        active_jobs: Vec::new(),
        source_base_priority: 128,
        bot_base_priority: 128,
        core_state: Default::default(),
        core_ledger: Vec::new(),
    };
    let opts = ForkOptions {
        hint: Some(HintSpec::new("tail-hint")),
        ..ForkOptions::default()
    };
    let env = ThreadEnv::new(
        host,
        Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, opts, env).expect("fork");
    let fork_messages = fork.logical_messages();
    assert_eq!(fork_messages.len(), 5);
    assert_eq!(full_fingerprint(fork_messages[..2].to_vec()), prefix_fp);
    // Cleanup/hint appended after prefix never modify prefix fingerprint.
    assert_eq!(full_fingerprint(prefix.messages.to_vec()), prefix_fp);
    // Cleanups are only in tail; no prefix message ids remapped.
    assert_eq!(fork_messages[0].id, m1.id);
    assert_eq!(fork_messages[1].id, m2.id);
}

#[test]
fn reference_counting_does_not_use_clone_counters() {
    // Marker test asserting zero prefix copy through Arc pointer identity and strong counts.
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let message = synth_message(&ids, &source, "only", MessageSource::User, now);
    let prefix = append_segment(None, &ids, &source, Vec::new(), vec![message]);
    assert_eq!(Arc::strong_count(&prefix), 1);
    let point = synth_point(source, bot, Some(Arc::clone(&prefix)));
    assert_eq!(Arc::strong_count(&prefix), 2);
    let env = ThreadEnv::new(
        host,
        Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, ForkOptions::default(), env).expect("fork");
    assert_eq!(Arc::strong_count(&prefix), 2);
    assert!(Arc::ptr_eq(
        fork.chain_head().unwrap().parent.as_ref().unwrap(),
        &prefix
    ));
    assert!(Arc::ptr_eq(
        &prefix.messages,
        &fork.chain_head().unwrap().parent.as_ref().unwrap().messages
    ));
}

#[test]
fn init_batches_publish_exactly_once_for_s3_attach() {
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("ok")]));
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let root = make_root_with_hooks(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let (subscriber, batches_rx) = recording_subscriber();
    root.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    assert!(root.initial_batch().is_some());
    assert_eq!(subscriber.published.load(Ordering::SeqCst), 0);
    let init = root.publish_initial_batch().expect("root init batch");
    assert_eq!(init.thread_id, *root.id());
    assert_eq!(init.segment.as_ref().unwrap().parent_segment_id, None);
    assert_eq!(
        init.segment.as_ref().unwrap().segment_id,
        root.chain_head().unwrap().id
    );
    assert_eq!(init.events.len(), 1);
    assert!(matches!(
        init.events[0].payload,
        EventPayload::ThreadCreated(_)
    ));
    assert!(init.events[0].kind.is_durable());
    let received = recv_timeout(&batches_rx, 5000).expect("root init batch received");
    assert_eq!(received.segment, init.segment);
    assert_eq!(subscriber.published.load(Ordering::SeqCst), 1);
    assert!(host.wait_tasks_idle());
    assert_eq!(subscriber.deliveries.load(Ordering::SeqCst), 1);
    assert!(root.publish_initial_batch().is_none());
    assert!(root.initial_batch().is_none());
    assert_eq!(subscriber.published.load(Ordering::SeqCst), 1);
    assert!(root.take_initial_batch().is_none());

    // Taking the batch explicitly yields it once without publishing.
    let manual = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        ThreadHooks::default(),
    );
    let (manual_subscriber, _manual_rx) = recording_subscriber();
    manual.subscribe(manual_subscriber);
    let taken = manual.take_initial_batch().expect("taken init batch");
    assert!(matches!(
        taken.events[0].payload,
        EventPayload::ThreadCreated(_)
    ));
    assert!(manual.publish_initial_batch().is_none());

    // Fork init batch carries created/forked and is delivered once with parent head meta.
    let item = make_item(&host, "source", Delivery::Steer, true);
    root.enqueue_inbox_sync(item).expect("enqueue source");
    let _ = recv_timeout(&settled_rx, 5000).expect("source settled");
    let source_head = root.chain_head().unwrap();
    let point = root.capture_fork_point_via_lane();
    let fork_driver = RecordingDriver::new(MockScript::new(vec![]));
    let fork_opts = ForkOptions {
        hint: Some(HintSpec::new("fork-task")),
        ..ForkOptions::default()
    };
    let fork_env = ThreadEnv::new(
        host.clone(),
        Arc::clone(&fork_driver) as Arc<dyn ModelDriver>,
    );
    let fork = Thread::from_fork(point, fork_opts, fork_env).expect("fork");
    let fork_head = fork.chain_head().unwrap();
    let fork_segments_before = fork.logical_history().segments().len();
    let (fork_subscriber, fork_batches) = recording_subscriber();
    fork.subscribe(Arc::clone(&fork_subscriber) as Arc<dyn ThreadSubscriber>);
    let fork_init = fork.publish_initial_batch().expect("fork init batch");
    assert_eq!(fork_init.thread_id, *fork.id());
    let fork_meta = fork_init.segment.as_ref().unwrap();
    assert_eq!(fork_meta.segment_id, fork_head.id);
    assert_eq!(fork_meta.parent_segment_id, Some(source_head.id.clone()));
    assert!(matches!(
        fork_init.events[0].payload,
        EventPayload::ThreadCreated(_)
    ));
    assert!(matches!(
        fork_init.events[1].payload,
        EventPayload::ThreadForked(_)
    ));
    assert_eq!(fork_init.events.len(), fork_head.events.len());
    let fork_received = recv_timeout(&fork_batches, 5000).expect("fork init received");
    assert_eq!(fork_received.segment, fork_init.segment);
    assert_eq!(fork_subscriber.published.load(Ordering::SeqCst), 1);
    assert!(host.wait_tasks_idle());
    assert_eq!(fork_subscriber.deliveries.load(Ordering::SeqCst), 1);
    assert!(fork.publish_initial_batch().is_none());
    assert_eq!(fork_subscriber.published.load(Ordering::SeqCst), 1);
    assert_eq!(
        fork.logical_history().segments().len(),
        fork_segments_before
    );
    let _ = &host;
}

#[test]
fn inv_thr_10_fork_init_fixed_order_filters_background_snapshot_and_permissions() {
    // Fork init keeps cancellation cleanup, then ForkHint -> BackgroundTaskSnapshot
    // -> UnfinishedToolCalls -> ToolPermissions -> ToolUnavailable special blocks.
    struct SourceTools;
    impl ToolSource for SourceTools {
        fn specs(&self, _ctx: &TaskContext) -> Vec<ToolSpec> {
            vec![
                ToolSpec::new("waitable_tool", json_object(""))
                    .with_waitability(Waitability::Waitable),
                ToolSpec::new("plain_tool", json_object(""))
                    .with_waitability(Waitability::NonWaitable),
            ]
        }
        fn start(
            &self,
            _call: ToolCallRequest,
            _ctx: &TaskContext,
        ) -> Result<ToolExecution, ToolError> {
            Ok(ToolExecution::ok("x"))
        }
    }
    struct UnavailableProposal;
    impl ContextHook for UnavailableProposal {
        fn special_proposals(
            &self,
            _ctx: &WakeCtx,
            boundary: SpecialBoundary,
        ) -> Vec<SpecialBlockProposal> {
            if boundary != SpecialBoundary::ForkInit {
                return Vec::new();
            }
            vec![SpecialBlockProposal::new(
                MessageSource::System,
                Provenance::System,
                SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
                    status: ToolUnavailableStatus::Unavailable,
                    message: agos_domain::special::TOOL_UNAVAILABLE_MESSAGE.to_owned(),
                    tools: vec!["missing_tool".to_owned()],
                }),
            )]
        }
    }
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let prefix = append_segment(None, &ids, &source, Vec::new(), Vec::new());
    let call = ids.next_tool_call_id();
    let job_wait = ids.next_tool_call_id();
    let job_plain = ids.next_tool_call_id();
    let job_missing = ids.next_tool_call_id();
    let point = ForkPoint {
        source: source.clone(),
        bot,
        head: Some(prefix),
        open_tools: vec![OpenToolSnapshot {
            call_id: call.clone(),
            turn_id: ids.next_turn_id(),
            reply_message_id: ids.next_message_id(),
            provider_call_id: None,
            tool_name: "waitable_tool".to_owned(),
            input: json_object("x"),
            idempotency_key: call.as_str().to_owned(),
            attempt: 1,
        }],
        open_turns: vec![OpenTurnSnapshot {
            turn_id: ids.next_turn_id(),
            trigger_message_id: ids.next_message_id(),
            reply_message_id: ids.next_message_id(),
            state: OpenTurnState::Requested,
        }],
        active_jobs: vec![
            JobSnapshot {
                job_id: job_wait.clone(),
                call_id: job_wait.clone(),
                tool_name: "waitable_tool".to_owned(),
                job_type: JobType::Shell,
                status: JobStatus::Running,
                child_thread_id: None,
            },
            JobSnapshot {
                job_id: job_plain.clone(),
                call_id: job_plain.clone(),
                tool_name: "plain_tool".to_owned(),
                job_type: JobType::Shell,
                status: JobStatus::Running,
                child_thread_id: None,
            },
            JobSnapshot {
                job_id: job_missing.clone(),
                call_id: job_missing.clone(),
                tool_name: "missing_tool".to_owned(),
                job_type: JobType::Shell,
                status: JobStatus::Running,
                child_thread_id: None,
            },
        ],
        source_base_priority: 128,
        bot_base_priority: 128,
        core_state: Default::default(),
        core_ledger: Vec::new(),
    };
    let hooks = ThreadHooks {
        context_hooks: vec![Arc::new(UnavailableProposal) as Arc<dyn ContextHook>],
        tool_sources: vec![Arc::new(SourceTools) as Arc<dyn ToolSource>],
        ..ThreadHooks::default()
    };
    let env = ThreadEnv {
        host,
        hook_host: None,
        hooks,
        driver: Arc::new(MockDriver::new(MockScript::new(vec![]))),
        max_model_retries: 3,
    };
    let opts = ForkOptions {
        origin: ThreadOrigin::Automated,
        durability: agos_thread::Durability::Ephemeral,
        ownership: Ownership::BotRootDetached,
        priority: PriorityPolicy::LowFloor(200),
        driver: None,
        tool_policy: ToolPolicy::Allow(["waitable_tool".into()].into_iter().collect()),
        task_tag: Some(TaskTag::new("task")),
        budgets: TaskBudgets::default(),
        hint: Some(HintSpec::new("branch title")),
    };
    let fork = Thread::from_fork(point, opts, env).expect("fork");
    let head = fork.chain_head().unwrap();
    assert_eq!(head.messages.len(), 6);
    assert_eq!(head.events.len(), 12);
    assert!(matches!(
        &head.events[11].payload,
        EventPayload::ThreadCoreStateUpdated(payload)
            if payload.state.permissions.is_some()
    ));
    assert!(fork.core_state().permissions.is_some());
    // Cleanup cancellation result remains a normal canonical message.
    assert!(matches!(
        head.messages[0].content.as_slice(),
        [ContentBlock::ToolResult {
            call_id,
            is_error: true,
            ..
        }] if call_id == &call
    ));
    assert!(matches!(
        &head.events[2].payload,
        EventPayload::ToolCallFailed(_)
    ));
    assert!(matches!(
        &head.events[3].payload,
        EventPayload::MessageAppended(_)
    ));
    assert!(matches!(
        &head.events[4].payload,
        EventPayload::ModelFailed(_)
    ));
    assert!(matches!(
        &head.events[5].payload,
        EventPayload::InboxDelivered(payload) if payload.message.id == head.messages[1].id
    ));
    assert!(matches!(
        &head.events[6].payload,
        EventPayload::MessageAppended(message) if message.id == head.messages[2].id
    ));
    assert!(matches!(
        &head.events[7].payload,
        EventPayload::MessageAppended(message) if message.id == head.messages[3].id
    ));
    assert!(matches!(
        &head.events[8].payload,
        EventPayload::MessageAppended(message) if message.id == head.messages[4].id
    ));
    assert!(matches!(
        &head.events[9].payload,
        EventPayload::MessageAppended(message) if message.id == head.messages[5].id
    ));
    let kinds: Vec<SpecialKind> = head
        .messages
        .iter()
        .skip(1)
        .map(|message| match message.content.as_slice() {
            [ContentBlock::Special(special)] => special.kind,
            other => panic!("expected single special block, got {other:?}"),
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            SpecialKind::ForkHint,
            SpecialKind::BackgroundTaskSnapshot,
            SpecialKind::UnfinishedToolCalls,
            SpecialKind::ToolPermissions,
            SpecialKind::ToolUnavailable,
        ]
    );
    match &head.messages[1].content[0] {
        ContentBlock::Special(special) => match &special.payload {
            SpecialPayload::ForkHint(payload) => {
                assert_eq!(payload.title.as_deref(), Some("branch title"));
                assert_eq!(payload.source_thread_id, source);
            }
            other => panic!("unexpected ForkHint {other:?}"),
        },
        _ => unreachable!(),
    }
    match &head.messages[2].content[0] {
        ContentBlock::Special(special) => match &special.payload {
            SpecialPayload::BackgroundTaskSnapshot(payload) => {
                assert_eq!(payload.jobs.len(), 1);
                assert_eq!(payload.jobs[0].job_id, job_wait);
                assert_eq!(payload.jobs[0].tool_name, "waitable_tool");
                assert!(payload.jobs[0].description.is_none());
            }
            other => panic!("unexpected BackgroundTaskSnapshot {other:?}"),
        },
        _ => unreachable!(),
    }
    match &head.messages[3].content[0] {
        ContentBlock::Special(special) => match &special.payload {
            SpecialPayload::UnfinishedToolCalls(payload) => {
                assert_eq!(payload.calls.len(), 1);
                assert_eq!(payload.calls[0].call_id, call);
                assert_eq!(
                    payload.calls[0].reason,
                    agos_model::UNFINISHED_TOOL_CALL_REASON
                );
            }
            other => panic!("unexpected UnfinishedToolCalls {other:?}"),
        },
        _ => unreachable!(),
    }
    match &head.messages[4].content[0] {
        ContentBlock::Special(special) => match &special.payload {
            SpecialPayload::ToolPermissions(payload) => {
                assert_eq!(payload.allowed, vec!["waitable_tool".to_owned()]);
                assert_eq!(payload.forbidden, vec!["plain_tool".to_owned()]);
                assert!(payload.message.contains("allowed tools: waitable_tool"));
                assert!(payload.message.contains("forbidden tools: plain_tool"));
            }
            other => panic!("unexpected ToolPermissions {other:?}"),
        },
        _ => unreachable!(),
    }
    match &head.messages[5].content[0] {
        ContentBlock::Special(special) => match &special.payload {
            SpecialPayload::ToolUnavailable(payload) => {
                assert_eq!(payload.tools, vec!["missing_tool".to_owned()]);
                assert_eq!(payload.status, ToolUnavailableStatus::Unavailable);
            }
            other => panic!("unexpected ToolUnavailable {other:?}"),
        },
        _ => unreachable!(),
    }
    let _ = now;
}

#[test]
fn inv_thr_10_fork_title_with_outer_marker_is_sanitized_not_panicked() {
    // INV-THR-10 / INV-MOD-6: a client-supplied fork title containing outer
    // markers must not panic or invalidate the init segment; the ForkHint title
    // is escaped and its own marker renders exactly once.
    let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
        vec![],
    ))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let source = ids.next_thread_id();
    let bot = ids.next_bot_id();
    let point = synth_point(source.clone(), bot, None);
    let env = ThreadEnv::new(host, driver);
    let title = format!("{FORK_HINT_MARKER} branch {JOB_NOTIFICATION_MARKER}");
    let options = ForkOptions {
        hint: Some(HintSpec::new(title.clone())),
        ..ForkOptions::default()
    };
    let fork = Thread::from_fork_titled(point, options, env, Some(title))
        .expect("marker title must not panic or fail fork");
    let messages = fork.logical_messages();
    let message = messages
        .iter()
        .find(|message| {
            message.content.iter().any(|block| {
                matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ForkHint)
            })
        })
        .expect("fork hint message");
    let [ContentBlock::Special(special)] = message.content.as_slice() else {
        panic!("expected single special block");
    };
    let SpecialPayload::ForkHint(payload) = &special.payload else {
        panic!("expected ForkHint");
    };
    let sanitized_title = payload.title.as_deref().expect("title present");
    assert!(!sanitized_title.contains(FORK_HINT_MARKER));
    assert!(!sanitized_title.contains(JOB_NOTIFICATION_MARKER));
    assert!(sanitized_title.contains("&lt;agos_forked&gt;"));
    let rendered = render_special(special).expect("render fork hint");
    assert_eq!(rendered.matches(FORK_HINT_MARKER).count(), 1);
}
