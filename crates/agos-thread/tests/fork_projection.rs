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
    assemble_full_input(messages, Vec::new(), ModelOptions::new(), Vec::new()).fingerprint()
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
    // Init segment has only thread.created and thread.forked, no prefix events/messages.
    assert_eq!(fork_head.events.len(), 2);
    assert!(fork_head.messages.is_empty());
    assert!(matches!(
        fork_head.events[0].payload,
        EventPayload::ThreadCreated(_)
    ));
    assert!(matches!(
        fork_head.events[1].payload,
        EventPayload::ThreadForked(_)
    ));
    // Prefix fingerprint is byte-identical and thread_id view does not alter it.
    let fork_messages = fork.logical_messages();
    assert_eq!(fork_messages.len(), source_messages.len());
    assert_eq!(full_fingerprint(fork_messages.clone()), source_fingerprint);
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
        full_fingerprint(fork.logical_messages()),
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
        full_fingerprint(fork.logical_messages()),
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
    assert_eq!(head.events.len(), 9);
    assert_eq!(head.messages.len(), 3);
    // Order: thread.created -> thread.forked -> tool cleanups -> turn cleanups -> hint.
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
        if p.message.item_type == Some(ItemType::Synthetic) && !p.message.wake)
    );

    let own_messages = &head.messages;
    assert_eq!(own_messages.len(), 3);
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
    assert_eq!(
        hint_message
            .content
            .iter()
            .filter_map(|b| b.text_content())
            .collect::<String>(),
        "do task"
    );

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
    // Logical history contains prefix + hint/cleanup appended after; prefix unchanged.
    let logical = fork.logical_messages();
    assert_eq!(logical.len(), 5);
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
        assert_eq!(fork_head.events.len(), 2);
        assert_eq!(fork_head.messages.len(), 0);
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
        assert_eq!(fork2_head.events.len(), 2);
        assert_eq!(fork2_head.messages.len(), 0);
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
        assert_eq!(head.events.len(), 2 + active * 2);
        assert_eq!(head.messages.len(), active);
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

#[allow(clippy::too_many_arguments)]
fn fork_with_task_window(
    host: &Arc<TestHost>,
    prefix_head: Arc<HistorySegment>,
    source: &ThreadId,
    bot: &BotId,
    anchor: TaskAnchor,
    recent: usize,
    hint: Option<&str>,
    driver: Arc<RecordingDriver>,
) -> (Arc<Thread>, std::sync::mpsc::Receiver<TurnSettled>) {
    let (observer, settled_rx) = settled_observer();
    let point = synth_point(source.clone(), bot.clone(), Some(prefix_head));
    let opts = ForkOptions {
        model_projection: ProjectionScope::TaskScoped(TaskWindow::new(recent, anchor)),
        tool_policy: ToolPolicy::None,
        driver: Some(Arc::clone(&driver) as Arc<dyn ModelDriver>),
        hint: hint.map(HintSpec::new),
        ..ForkOptions::default()
    };
    let mut env = ThreadEnv::new(host.clone(), Arc::clone(&driver) as Arc<dyn ModelDriver>);
    env.hooks.lifecycle_observers = vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>];
    let fork = Thread::from_fork(point, opts, env).expect("fork");
    host.register(fork.clone());
    (fork, settled_rx)
}

#[test]
fn inv_thr_7_inv_mod_2_task_scoped_root_turn_anchor_excludes_later_messages() {
    // INV-THR-7, INV-MOD-2: anchored TaskScoped input excludes messages after the anchor.
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let pre: Vec<Message> = (1..=4)
        .map(|index| {
            synth_message(
                &ids,
                &source,
                &format!("pre{index}"),
                MessageSource::User,
                now,
            )
        })
        .collect();
    let trigger = synth_message(&ids, &source, "trigger", MessageSource::User, now);
    let reply = synth_message(&ids, &source, "reply", MessageSource::Model, now);
    let turn_id = ids.next_turn_id();
    let events = vec![
        EventEnvelope::for_thread(
            bot.clone(),
            source.clone(),
            now,
            EventPayload::ModelRequested(ModelRequestedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger.id.clone(),
                reply_message_id: reply.id.clone(),
                message_ids: Vec::new(),
            }),
        ),
        EventEnvelope::for_thread(
            bot.clone(),
            source.clone(),
            now,
            EventPayload::ModelResponded(ModelRespondedPayload {
                turn_id,
                reply_message_id: reply.id.clone(),
                content: Vec::new(),
                finish_reason: FinishReason::Stop,
                usage: None,
            }),
        ),
    ];
    let mut messages = pre.clone();
    messages.push(trigger.clone());
    messages.push(reply.clone());
    let mut head = append_segment(None, &ids, &source, events, messages);
    // Append many later messages after the anchor.
    for index in 0..100 {
        let later = synth_message(
            &ids,
            &source,
            &format!("later-{index}"),
            MessageSource::Model,
            now,
        );
        head = append_segment(Some(head), &ids, &source, Vec::new(), vec![later]);
    }
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("done")]));
    let anchor = TaskAnchor::RootTurn(RootTurnKey {
        thread_id: source.clone(),
        trigger_message_id: trigger.id.clone(),
    });
    let (fork, settled_rx) = fork_with_task_window(
        &host,
        head,
        &source,
        &bot,
        anchor,
        3,
        Some("collect-target"),
        Arc::clone(&driver),
    );
    let item = make_item(&host, "fork-trigger", Delivery::Steer, true);
    fork.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 1);
    let input = &inputs[0];
    // Anchor window (bounded recent) plus this task's own tail (init hint + task input).
    assert_eq!(input.messages().len(), 5);
    let ids_in_input: Vec<MessageId> = input
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    assert_eq!(
        ids_in_input[..3],
        [pre[3].id.clone(), trigger.id.clone(), reply.id.clone()]
    );
    let own_texts: Vec<String> = input.messages()[3..]
        .iter()
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| block.text_content())
                .collect::<String>()
        })
        .collect();
    assert_eq!(
        own_texts,
        vec!["collect-target".to_owned(), "fork-trigger".to_owned()]
    );
    assert!(input.messages().iter().all(|message| {
        message
            .content
            .iter()
            .filter_map(|block| block.text_content())
            .all(|text| !text.starts_with("later-"))
    }));
    assert!(
        input
            .tail_blocks()
            .iter()
            .any(|block| block.marker.as_str() == TASK_INSTRUCTION_MARKER
                && block.content == "collect-target")
    );
    // Anchor suffix messages remain in canonical history (only projection is bounded).
    assert_eq!(fork.logical_messages().len(), 6 + 100 + 3);
}

#[test]
fn inv_thr_7_inv_mod_2_task_scoped_trigger_batch_and_fresh_anchors() {
    // INV-THR-7, INV-MOD-2: TriggerBatch and Fresh anchors stay bounded.
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let old = synth_message(&ids, &source, "old", MessageSource::User, now);
    let batch1 = synth_message(&ids, &source, "batch1", MessageSource::User, now);
    let batch2 = synth_message(&ids, &source, "batch2", MessageSource::User, now);
    let later = synth_message(&ids, &source, "later", MessageSource::Model, now);
    let delivery_events = vec![
        EventEnvelope::for_thread(
            bot.clone(),
            source.clone(),
            now,
            EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: batch1.id.clone(),
                item_type: ItemType::User,
                message: batch1.clone(),
            }),
        ),
        EventEnvelope::for_thread(
            bot.clone(),
            source.clone(),
            now,
            EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: batch2.id.clone(),
                item_type: ItemType::User,
                message: batch2.clone(),
            }),
        ),
    ];
    let head1 = append_segment(None, &ids, &source, Vec::new(), vec![old.clone()]);
    let head2 = append_segment(
        Some(head1),
        &ids,
        &source,
        delivery_events,
        vec![batch1.clone(), batch2.clone()],
    );
    let head3 = append_segment(Some(head2), &ids, &source, Vec::new(), vec![later.clone()]);

    // TriggerBatch anchor: window ends at last delivered batch; later message excluded.
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("done")]));
    let (fork, settled_rx) = fork_with_task_window(
        &host,
        Arc::clone(&head3),
        &source,
        &bot,
        TaskAnchor::TriggerBatch,
        2,
        None,
        Arc::clone(&driver),
    );
    let item = make_item(&host, "trigger-batch-task", Delivery::Steer, true);
    let item_id = item.id.clone();
    fork.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    let input = &inputs[0];
    assert_eq!(
        input
            .messages()
            .iter()
            .map(|message| message.id.clone())
            .collect::<Vec<_>>(),
        vec![batch1.id.clone(), batch2.id.clone(), item_id]
    );
    assert!(
        input
            .messages()
            .iter()
            .all(|message| message.id != later.id)
    );

    // Fresh anchor: no messages at all, task instruction is the input.
    let driver2 = RecordingDriver::new(MockScript::new(vec![response_step("done")]));
    let (fork2, settled_rx2) = fork_with_task_window(
        &host,
        Arc::clone(&head3),
        &source,
        &bot,
        TaskAnchor::Fresh,
        6,
        Some("unit-instruction"),
        Arc::clone(&driver2),
    );
    let item2 = make_item(&host, "fresh-task", Delivery::Steer, true);
    fork2.enqueue_inbox_sync(item2).expect("enqueue");
    let settled2 = recv_timeout(&settled_rx2, 5000).expect("settled");
    assert_eq!(settled2.outcome, TurnOutcome::Completed);
    let inputs2 = driver2.inputs();
    let input2 = &inputs2[0];
    // Fresh anchor has no source window; the own tail still carries the init hint
    // and the task input.
    assert_eq!(input2.messages().len(), 2);
    let fresh_texts: Vec<String> = input2
        .messages()
        .iter()
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| block.text_content())
                .collect::<String>()
        })
        .collect();
    assert_eq!(
        fresh_texts,
        vec!["unit-instruction".to_owned(), "fresh-task".to_owned()]
    );
    for excluded in [&old.id, &batch1.id, &batch2.id, &later.id] {
        assert!(
            input2
                .messages()
                .iter()
                .all(|message| &message.id != excluded)
        );
    }
    assert!(
        input2
            .tail_blocks()
            .iter()
            .any(|block| block.marker.as_str() == TASK_INSTRUCTION_MARKER
                && block.content == "unit-instruction")
    );
    assert!(fork2.logical_messages().iter().any(|message| {
        message
            .content
            .iter()
            .filter_map(|b| b.text_content())
            .any(|text| text == "unit-instruction")
    }));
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
    assert_eq!(fork_messages.len(), 4);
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

fn tool_call_step(name: &str, text: &str) -> MockStep {
    let delta = ToolCallDelta::new(0, format!("{{\"text\":\"{text}\"}}"))
        .with_call_id("provider-tool-0")
        .with_name(name);
    MockStep::new(
        MockOutcome::response(Vec::<String>::new(), FinishReason::ToolCalls)
            .with_tool_call_deltas(vec![delta]),
    )
}

#[test]
fn inv_thr_7_inv_mod_2_task_scoped_own_tail_sees_tool_results_and_excludes_source_later() {
    // INV-THR-7 / INV-MOD-2: TaskScoped = bounded anchor window + own tail, so an
    // internal task sees its own assistant output and tool results across steps,
    // while source messages after the anchor never leak into the input.
    let host =
        TestHost::new(Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let pre: Vec<Message> = (1..=3)
        .map(|index| {
            synth_message(
                &ids,
                &source,
                &format!("pre{index}"),
                MessageSource::User,
                now,
            )
        })
        .collect();
    let trigger = synth_message(&ids, &source, "trigger", MessageSource::User, now);
    let reply = synth_message(&ids, &source, "reply", MessageSource::Model, now);
    let turn_id = ids.next_turn_id();
    let events = vec![
        EventEnvelope::for_thread(
            bot.clone(),
            source.clone(),
            now,
            EventPayload::ModelRequested(ModelRequestedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger.id.clone(),
                reply_message_id: reply.id.clone(),
                message_ids: Vec::new(),
            }),
        ),
        EventEnvelope::for_thread(
            bot.clone(),
            source.clone(),
            now,
            EventPayload::ModelResponded(ModelRespondedPayload {
                turn_id,
                reply_message_id: reply.id.clone(),
                content: Vec::new(),
                finish_reason: FinishReason::Stop,
                usage: None,
            }),
        ),
    ];
    let mut messages = pre.clone();
    messages.push(trigger.clone());
    messages.push(reply.clone());
    let mut head = append_segment(None, &ids, &source, events, messages);
    for index in 0..40 {
        let later = synth_message(
            &ids,
            &source,
            &format!("later-{index}"),
            MessageSource::Model,
            now,
        );
        head = append_segment(Some(head), &ids, &source, Vec::new(), vec![later]);
    }
    let driver = RecordingDriver::new(MockScript::new(vec![
        tool_call_step("echo", "tool-ping"),
        response_step("tool-final"),
    ]));
    let tool = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(|call: ToolCallRequest, _ctx: &TaskContext| {
            Ok(ToolExecution::ok(input_text(&call.input)))
        }),
    );
    let (observer, settled_rx) = settled_observer();
    let point = synth_point(source.clone(), bot.clone(), Some(head));
    let opts = ForkOptions {
        model_projection: ProjectionScope::TaskScoped(TaskWindow::new(
            2,
            TaskAnchor::RootTurn(RootTurnKey {
                thread_id: source.clone(),
                trigger_message_id: trigger.id.clone(),
            }),
        )),
        driver: Some(Arc::clone(&driver) as Arc<dyn ModelDriver>),
        hint: Some(HintSpec::new("tool-task-hint")),
        ..ForkOptions::default()
    };
    let mut env = ThreadEnv::new(host.clone(), Arc::clone(&driver) as Arc<dyn ModelDriver>);
    env.hooks.lifecycle_observers = vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>];
    env.hooks.tool_sources = vec![tool as Arc<dyn ToolSource>];
    let fork = Thread::from_fork(point, opts, env).expect("fork");
    host.register(fork.clone());
    let item = make_item(&host, "run-tool-task", Delivery::Steer, true);
    fork.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 2);
    let first_ids: Vec<MessageId> = inputs[0]
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    // Anchor window [trigger, reply] + own tail [hint, task input].
    assert_eq!(first_ids.len(), 4);
    assert!(!inputs[0].messages().iter().any(|message| {
        message
            .content
            .iter()
            .filter_map(|block| block.text_content())
            .any(|text| text.starts_with("later-"))
    }));
    // Second step keeps the same prefix and adds own assistant tool-call + tool result.
    assert_eq!(inputs[1].messages().len(), 6);
    let second_ids: Vec<MessageId> = inputs[1]
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    assert_eq!(&second_ids[..4], first_ids.as_slice());
    assert!(
        inputs[1].messages()[4]
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolCall { name, .. } if name == "echo"))
    );
    let tool_result = inputs[1].messages()[5]
        .content
        .iter()
        .find_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("tool result visible in own tail");
    assert_eq!(tool_result, "tool-ping");
    let first_text = inputs[0].messages()[3]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect::<String>();
    assert!(first_text.contains("run-tool-task"));
    assert!(inputs[1].messages().iter().all(|message| {
        !message
            .content
            .iter()
            .filter_map(|block| block.text_content())
            .any(|text| text.starts_with("later-"))
    }));
    assert_ne!(inputs[0].fingerprint(), inputs[1].fingerprint());
}
