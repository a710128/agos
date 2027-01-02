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
        core_state: Default::default(),
        core_ledger: Vec::new(),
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
fn inv_thr_5_restart_root_pending_gate_ready_declined_cancelled_fence() {
    // INV-THR-5 / INV-PLG-6: restart root gate fence compares the captured batch
    // first item (RestartNotice id) while root identity stays effective original
    // trigger T for ledger/settlement consistency.
    for outcome in [
        GateOutcome::Ready,
        GateOutcome::Declined,
        GateOutcome::Cancelled,
    ] {
        let driver = RecordingDriver::new(MockScript::new(vec![response_step("restart-answer")]));
        let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let thread_id = ids.next_thread_id();
        let bot_id = ids.next_bot_id();
        let original_trigger = ids.next_message_id();
        let restart_notice_id = host.ids().next_message_id();
        let gate_id = host.ids().next_gate_id();
        let original_message = Message::from_parts(
            original_trigger.clone(),
            thread_id.clone(),
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("original question", Provenance::User)],
            true,
            "original",
            None,
            Timestamp::from_unix_millis(1_700_000_000_000),
        );
        let resumed_event = EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(1_700_000_000_001),
            EventPayload::TurnResumed(TurnResumedPayload {
                trigger_message_id: original_trigger.clone(),
                attempt: 1,
            }),
        );
        let head = Arc::new(HistorySegment::new(
            ids.next_segment_id(),
            thread_id.clone(),
            None,
            Arc::from([resumed_event]),
            Arc::from([original_message]),
        ));
        let notice_block = SpecialBlock::new(
            SpecialPayload::RestartNotice(RestartNoticePayload {
                attempt: 1,
                message: RESTART_NOTICE_MESSAGE.to_owned(),
            }),
            Provenance::System,
        )
        .unwrap();
        let restart_item = InboxItem::new(
            restart_notice_id.clone(),
            ItemType::Synthetic,
            Delivery::Steer,
            true,
            MessageSource::System,
            vec![ContentBlock::special(notice_block)],
            restart_notice_id.as_str(),
            host.now(),
        );
        let gate = Arc::new(QueueGate {
            decisions: Mutex::new(
                [GateDecision::Pending(gate_id.clone())]
                    .into_iter()
                    .collect(),
            ),
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let (observer, settled_rx) = settled_observer();
        let hooks = ThreadHooks {
            pre_response_gates: vec![Arc::clone(&gate) as Arc<dyn PreResponseGate>],
            lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..ThreadHooks::default()
        };
        let mut config = ThreadConfig::new(
            bot_id,
            thread_id.clone(),
            host.clone(),
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
        );
        config.env.hooks = hooks;
        let data = ThreadRestoreData {
            status: Some(LifecycleState::Active),
            head: Some(head),
            fork: None,
            pending_inbox: vec![restart_item],
            tool_calls: vec![],
            jobs: vec![],
            turns: vec![],
            checkpoints: vec![],
            resume_counts: BTreeMap::new(),
            terminal_error: None,
            terminal_error_target: None,
            interrupted_suspended: false,
            steer_changed_inbox_ids: vec![],
            auto_resume: true,
            core_state: CoreThreadState::new(),
            core_ledger: vec![],
        };
        let thread = Thread::restore(config, data).expect("restore restart root");
        host.register(thread.clone());
        thread.resume_recovered_work();
        assert_eq!(thread.pending_gate_id(), Some(gate_id.clone()));
        thread.gate_complete(gate_id, outcome);
        match outcome {
            GateOutcome::Ready => {
                assert!(wait_until_test(Duration::from_secs(5), || {
                    driver.inputs().iter().any(|input| {
                        input.messages().iter().any(|message| {
                            message.id == original_trigger
                                || message
                                    .content
                                    .iter()
                                    .any(|block| block.text_content() == Some("original question"))
                        })
                    })
                }));
                assert_eq!(thread.pending_gate_id(), None);
                assert!(thread.pending_inbox().is_empty());
                assert!(wait_until_test(Duration::from_secs(5), || {
                    thread.lifecycle_state() == LifecycleState::Active
                        && thread.pending_inbox().is_empty()
                }));
                let settled = recv_timeout(&settled_rx, 5000).expect("restart root settled");
                assert_eq!(settled.outcome, TurnOutcome::Completed);
                assert_eq!(settled.root.trigger_message_id, original_trigger);
            }
            GateOutcome::Declined | GateOutcome::Cancelled => {
                let _ = thread.capture_fork_point_via_lane();
                assert_eq!(thread.pending_gate_id(), None);
                assert_eq!(thread.pending_inbox().len(), 1);
                assert!(driver.inputs().is_empty());
                assert!(settled_rx.recv_timeout(Duration::from_millis(20)).is_err());
            }
        }
    }
}

fn wait_until_test<F: FnMut() -> bool>(timeout: Duration, mut predicate: F) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}
