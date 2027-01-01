#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

fn response_step(text: &str) -> MockStep {
    MockStep::new(MockOutcome::response(
        vec![text.to_owned()],
        FinishReason::Stop,
    ))
}

fn script_tool_calls(calls: Vec<ToolCallDelta>) -> MockStep {
    MockStep::new(
        MockOutcome::response(Vec::<String>::new(), FinishReason::ToolCalls)
            .with_tool_call_deltas(calls),
    )
}

fn tool_delta(index: u32, name: &str, text: &str) -> ToolCallDelta {
    ToolCallDelta::new(index, format!("{{\"text\":\"{text}\"}}"))
        .with_call_id(format!("provider-{index}"))
        .with_name(name)
}

struct QueueGate {
    decisions: Mutex<VecDeque<GateDecision>>,
    calls: std::sync::atomic::AtomicUsize,
}

impl PreResponseGate for QueueGate {
    fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.decisions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(GateDecision::Proceed)
    }
}

#[test]
fn inv_thr_5_gate_full_fence_batch_change_duplicate_and_declined() {
    // INV-THR-5: gate fence captures root identity and trigger batch; duplicate or
    // stale completions are dropped, Declined leaves input pending, and continuations
    // do not re-enter the gate.
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "echo", "x")]),
        response_step("after-tool"),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let gate_id_1 = host.ids().next_gate_id();
    let gate_id_2 = host.ids().next_gate_id();
    let gate_id_3 = host.ids().next_gate_id();
    let gate = Arc::new(QueueGate {
        decisions: Mutex::new(
            [
                GateDecision::Pending(gate_id_1.clone()),
                GateDecision::Pending(gate_id_2.clone()),
                GateDecision::Pending(gate_id_3.clone()),
            ]
            .into_iter()
            .collect(),
        ),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let tool = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(|call: ToolCallRequest, _ctx: &TaskContext| {
            Ok(ToolExecution::ok(input_text(&call.input)))
        }),
    );
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        pre_response_gates: vec![Arc::clone(&gate) as Arc<dyn PreResponseGate>],
        tool_sources: vec![tool as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let original = make_item(&host, "first", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(original.clone())
        .expect("enqueue original");
    assert_eq!(thread.pending_gate_id(), Some(gate_id_1.clone()));

    // A new steer changes the trigger batch while the gate is pending; Ready is stale.
    let extra = make_item(&host, "extra-steer", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(extra.clone())
        .expect("enqueue extra");
    assert_eq!(thread.pending_gate_id(), Some(gate_id_1.clone()));
    thread.gate_complete(gate_id_1.clone(), GateOutcome::Ready);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_inbox().len(), 2);
    assert!(driver.inputs().is_empty());
    assert!(host.wakes().is_empty());

    // Declined clears the gate and keeps both inputs pending without re-gating.
    let next = make_item(&host, "next", Delivery::Steer, true);
    thread.enqueue_inbox_sync(next).expect("enqueue next");
    assert_eq!(thread.pending_gate_id(), Some(gate_id_2.clone()));
    thread.gate_complete(gate_id_2.clone(), GateOutcome::Declined);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.pending_inbox().len(), 3);
    assert!(driver.inputs().is_empty());
    assert!(settled_rx.recv_timeout(Duration::from_millis(20)).is_err());

    // Cancelled cleans the gate; a further input can gate again and proceed.
    let final_item = make_item(&host, "go", Delivery::Steer, true);
    thread.enqueue_inbox_sync(final_item).expect("enqueue go");
    assert_eq!(thread.pending_gate_id(), Some(gate_id_3.clone()));
    thread.gate_complete(gate_id_3.clone(), GateOutcome::Ready);
    // Duplicate completion of the same gate id is idempotent and ignored.
    thread.gate_complete(gate_id_3.clone(), GateOutcome::Ready);
    let settled = recv_timeout(&settled_rx, 5000).expect("settled after tool continuation");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(observer.settled.lock().unwrap().len(), 1);
    // Gate ran once per gated activation; tool continuation bypassed it.
    assert_eq!(gate.calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(driver.inputs().len(), 2);
    assert!(observer.settled.lock().unwrap()[0].turn_ids.len() == 2);
}

#[test]
fn inv_thr_5_gate_cancelled_clears_and_late_completion_is_dropped() {
    // INV-THR-5: Cancelled outcome clears gate and leaves input pending; later Ready
    // for the old gate is dropped.
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("never")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let gate_id = host.ids().next_gate_id();
    let gate = Arc::new(QueueGate {
        decisions: Mutex::new(
            [GateDecision::Pending(gate_id.clone())]
                .into_iter()
                .collect(),
        ),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let hooks = ThreadHooks {
        pre_response_gates: vec![gate as Arc<dyn PreResponseGate>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "pending", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    assert_eq!(thread.pending_gate_id(), Some(gate_id.clone()));
    thread.gate_complete(gate_id.clone(), GateOutcome::Cancelled);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_inbox().len(), 1);
    thread.gate_complete(gate_id, GateOutcome::Ready);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_inbox().len(), 1);
    assert!(driver.inputs().is_empty());
    assert!(host.wakes().is_empty());
}

#[test]
fn max_tool_steps_budget_converges_to_terminal_failed_once() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "echo", "a")]),
        response_step("unused"),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let tool = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(|call: ToolCallRequest, _ctx: &TaskContext| {
            Ok(ToolExecution::ok(input_text(&call.input)))
        }),
    );
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        tool_sources: vec![tool as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let bot_id = host.ids().next_bot_id();
    let thread_id = host.ids().next_thread_id();
    let mut config = ThreadConfig::new(
        bot_id,
        thread_id,
        host.clone(),
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
    );
    config.env.hooks = hooks;
    config.budgets.max_tool_steps = Some(1);
    let thread = Thread::new_root(config);
    host.register(thread.clone());
    let item = make_item(&host, "go", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("tool budget settled");
    assert_eq!(settled.outcome, TurnOutcome::Failed);
    assert_eq!(driver.inputs().len(), 1);
    assert!(settled_rx.recv_timeout(Duration::from_millis(50)).is_err());
    assert_eq!(observer.settled.lock().unwrap().len(), 1);
    assert!(all_events(&thread).iter().any(|event| matches!(
        &event.payload,
        EventPayload::ModelFailed(payload) if payload.error.agos_code.as_deref() == Some("budget_exceeded")
    )));
}

#[test]
fn inv_thr_6_recovery_cancellation_settles_root_turn_once() {
    // INV-THR-6: recovery cancellation settles an unfinished root turn exactly once.
    let driver = Arc::new(MockDriver::new(MockScript::new(vec![]))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let trigger_id = ids.next_message_id();
    let reply_id = ids.next_message_id();
    let turn_id = ids.next_turn_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let trigger = Message::from_parts(
        trigger_id.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("work", Provenance::User)],
        true,
        "work",
        None,
        now,
    );
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::<[EventEnvelope]>::from([]),
        Arc::from([trigger]),
    ));
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Active),
        head: Some(head),
        fork: None,
        pending_inbox: vec![],
        tool_calls: vec![],
        jobs: vec![],
        turns: vec![
            RestoredTurn {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger_id.clone(),
                reply_message_id: reply_id.clone(),
                requested: true,
                responded: false,
                failed: false,
                checkpointed: false,
                history_only: false,
            },
            RestoredTurn {
                turn_id: ids.next_turn_id(),
                trigger_message_id: ids.next_message_id(),
                reply_message_id: ids.next_message_id(),
                requested: true,
                responded: true,
                failed: false,
                checkpointed: false,
                history_only: true,
            },
        ],
        checkpoints: vec![],
        resume_counts: BTreeMap::new(),
        terminal_error: None,
        terminal_error_target: None,
        interrupted_suspended: false,
        steer_changed_inbox_ids: vec![],
        auto_resume: false,
    };
    let (observer, settled_rx) = settled_observer();
    let mut config =
        ThreadConfig::new(bot_id, thread_id.clone(), host.clone(), Arc::clone(&driver));
    config.env.hooks.lifecycle_observers =
        vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>];
    let thread = Thread::restore(config, data).expect("restore");
    host.register(thread.clone());
    thread.recover().expect("recover");
    let settled = recv_timeout(&settled_rx, 1000).expect("recovery settled");
    assert_eq!(settled.outcome, TurnOutcome::Cancelled);
    assert_eq!(settled.root.trigger_message_id, trigger_id);
    assert_eq!(settled.turn_ids, vec![turn_id]);
    // Second recover is idempotent: no additional settled notification.
    thread.recover().expect("recover again");
    assert!(settled_rx.recv_timeout(Duration::from_millis(20)).is_err());
    assert_eq!(observer.settled.lock().unwrap().len(), 1);
}

#[test]
fn inv_thr_7_inv_mod_2_task_scoped_window_bounded_over_long_chain() {
    // INV-THR-7 / INV-MOD-2: long chains do not enlarge TaskScoped model input.
    let ids = DeterministicIdGenerator::new(1_600_000_000_000);
    let bot = ids.next_bot_id();
    let source = ids.next_thread_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let msg = |text: &str| {
        Message::from_parts(
            ids.next_message_id(),
            source.clone(),
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text(text, Provenance::User)],
            true,
            text.to_owned(),
            None,
            now,
        )
    };
    let pre: Vec<Message> = (0..8).map(|i| msg(&format!("pre-{i}"))).collect();
    let trigger = msg("trigger");
    let reply = msg("reply");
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
    let mut messages = pre;
    messages.push(trigger.clone());
    messages.push(reply.clone());
    let mut head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        source.clone(),
        None,
        Arc::from(events),
        Arc::from(messages),
    ));
    for index in 0..1200 {
        let later = msg(&format!("later-{index}"));
        head = Arc::new(HistorySegment::new(
            ids.next_segment_id(),
            source.clone(),
            Some(head),
            Arc::<[EventEnvelope]>::from([]),
            Arc::from([later]),
        ));
    }
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("done")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let point = ForkPoint {
        source: source.clone(),
        bot: bot.clone(),
        head: Some(head),
        open_tools: vec![],
        open_turns: vec![],
        active_jobs: vec![],
        source_base_priority: 100,
        bot_base_priority: 100,
    };
    let opts = ForkOptions {
        model_projection: ProjectionScope::TaskScoped(TaskWindow::new(
            4,
            TaskAnchor::RootTurn(RootTurnKey {
                thread_id: source.clone(),
                trigger_message_id: trigger.id.clone(),
            }),
        )),
        tool_policy: ToolPolicy::None,
        hint: Some(HintSpec::new("bounded-task")),
        ..ForkOptions::default()
    };
    let mut env = ThreadEnv::new(host.clone(), Arc::clone(&driver) as Arc<dyn ModelDriver>);
    env.hooks.lifecycle_observers = vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>];
    let fork = Thread::from_fork(point, opts, env).expect("fork");
    host.register(fork.clone());
    let item = make_item(&host, "go", Delivery::Steer, true);
    fork.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 1);
    // Bounded anchor window (4) + bounded own tail (init hint + task input).
    assert_eq!(inputs[0].messages().len(), 6);
    let keys: Vec<&str> = inputs[0]
        .messages()
        .iter()
        .map(|message| message.dedup_key.as_str())
        .collect();
    assert_eq!(&keys[..4], &["pre-6", "pre-7", "trigger", "reply"]);
    let own_texts: Vec<String> = inputs[0].messages()[4..]
        .iter()
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| block.text_content())
                .collect::<String>()
        })
        .collect();
    assert_eq!(own_texts, vec!["bounded-task".to_owned(), "go".to_owned()]);
    assert!(
        inputs[0]
            .messages()
            .iter()
            .all(|message| !message.dedup_key.starts_with("later-"))
    );
    assert!(
        inputs[0]
            .tail_blocks()
            .iter()
            .any(|block| block.marker.as_str() == TASK_INSTRUCTION_MARKER
                && block.content == "bounded-task")
    );
    assert_eq!(fork.logical_messages().len(), 8 + 2 + 1200 + 1 + 1 + 1);
}
