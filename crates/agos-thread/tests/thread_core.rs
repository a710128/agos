#![allow(missing_docs)]

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel, sync_channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use support::*;

fn script_response(chunks: &[&str]) -> MockStep {
    MockStep::new(MockOutcome::response(
        chunks.iter().map(|chunk| chunk.to_string()),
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

#[test]
fn inv_thr_6_ordinary_conversation_settles_once_with_rich_shape() {
    // INV-THR-6: settled is emitted exactly once with rich references.
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["hel", "lo"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks::default();
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let (subscriber, batches_rx) = recording_subscriber();
    let subscription_id = thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    let (observer, settled_rx) = settled_observer();

    let mut config_hooks = ThreadHooks::default();
    config_hooks
        .lifecycle_observers
        .push(Arc::clone(&observer) as Arc<dyn LifecycleObserver>);
    let _ = config_hooks;

    // Rebuild with observer registered before activation.
    drop(thread);
    drop(subscriber);
    let _ = subscription_id;
    let _ = batches_rx;
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["hel", "lo"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let (subscriber, batches_rx) = recording_subscriber();
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);

    let item = make_item(&host, "hello", Delivery::Steer, true);
    let trigger_id = item.id.clone();
    let stored = thread.enqueue_inbox_sync(item.clone()).expect("enqueue");
    assert_eq!(stored.id, trigger_id);

    let settled = recv_timeout(&settled_rx, 5000).expect("settled notification");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(settled.trigger_message_id, trigger_id);
    assert_eq!(settled.root.trigger_message_id, trigger_id);
    assert_eq!(settled.turn_ids.len(), 1);
    assert!(settled.tool_call_ids.is_empty());
    assert!(settled.final_reply_message_id.is_some());
    assert!(settled.message_ids.contains(&trigger_id));
    assert!(
        settled
            .message_ids
            .contains(settled.final_reply_message_id.as_ref().unwrap())
    );
    assert!(settled_rx.recv_timeout(Duration::from_millis(50)).is_err());
    assert_eq!(observer.settled.lock().unwrap().len(), 1);

    // Logical history contains delivered trigger and model reply.
    let messages = thread.logical_messages();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].id, trigger_id);
    assert_eq!(
        messages[0].source,
        MessageSource::Client {
            client_id: "cli".to_owned()
        }
    );
    assert_eq!(messages[1].source, MessageSource::Model);
    let reply_text: String = messages[1]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect();
    assert_eq!(reply_text, "hello");
    assert_eq!(messages[1].thread_id, *thread.id());
    let reply_id = messages[1].id.clone();
    assert_eq!(settled.final_reply_message_id, Some(reply_id));

    let events = all_events(&thread);
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::InboxEnqueued(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::InboxDelivered(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelRequested(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelResponded(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::MessageAppended(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::StepCheckpointed(_)))
    );
    // Durable batches carry SegmentMeta; volatile batches do not.
    let batch = wait_for_batch(&batches_rx, |batch| {
        batch
            .events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelRequested(_)))
    })
    .expect("durable model batch");
    assert!(batch.segment.is_some());
    assert!(batch.events.iter().all(|event| event.kind.is_durable()));
    let volatile_count = subscriber
        .batches
        .lock()
        .unwrap()
        .iter()
        .filter(|batch| batch.segment.is_none())
        .count();
    assert!(volatile_count > 0);
    for batch in subscriber.batches.lock().unwrap().iter() {
        if let Some(meta) = &batch.segment {
            assert!(meta.segment_id.as_str().starts_with("seg_"));
            assert!(batch.is_durable());
        }
    }
    // The input recorded by the driver has no request-level temporary injection and one canonical message.
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].messages().len(), 1);
    assert_eq!(host.slot_releases(), 1);
}

#[test]
fn inv_thr_2_inv_mod_1_context_hook_runs_outside_state_lock_and_projection_is_stable() {
    // INV-THR-2: hook executes outside state lock with a read-only snapshot.
    // INV-MOD-1: identical history and parameters yield identical projections.
    let seen_lock_free = Arc::new(AtomicBool::new(false));
    let hook_thread: Arc<Mutex<Option<std::sync::Weak<Thread>>>> = Arc::new(Mutex::new(None));
    struct ProbeHook {
        thread: Arc<Mutex<Option<std::sync::Weak<Thread>>>>,
        seen_lock_free: Arc<AtomicBool>,
    }
    impl ContextHook for ProbeHook {
        fn special_proposals(
            &self,
            ctx: &WakeCtx,
            boundary: SpecialBoundary,
        ) -> Vec<SpecialBlockProposal> {
            if boundary != SpecialBoundary::FirstModelRequest {
                return Vec::new();
            }
            let thread = self
                .thread
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|weak| weak.upgrade());
            let free = thread
                .as_ref()
                .is_some_and(|thread| thread.state_lock_available());
            self.seen_lock_free.store(free, Ordering::SeqCst);
            // Read-only snapshot includes the delivered trigger message.
            assert!(!ctx.history.segments().is_empty());
            vec![SpecialBlockProposal::new(
                MessageSource::System,
                Provenance::System,
                SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
                    status: ToolUnavailableStatus::Unavailable,
                    message: agos_model::TOOL_UNAVAILABLE_MESSAGE.to_owned(),
                    tools: vec!["extra_tool".to_owned()],
                }),
            )]
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_response(&["a"]),
        script_response(&["b"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        context_hooks: vec![Arc::new(ProbeHook {
            thread: Arc::clone(&hook_thread),
            seen_lock_free: Arc::clone(&seen_lock_free),
        }) as Arc<dyn ContextHook>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    *hook_thread.lock().unwrap() = Some(Arc::downgrade(&thread));
    let item = make_item(&host, "one", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let _settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert!(seen_lock_free.load(Ordering::SeqCst));
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 1);
    let special_blocks: Vec<_> = inputs[0]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::ToolUnavailable => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(special_blocks.len(), 1);
    assert_eq!(special_blocks[0].marker, "<agos_tool_unavailable>");
    // Deterministic projection: rebuild from same history messages.
    let rebuilt = assemble_full_input(
        inputs[0].messages().to_vec(),
        Vec::new(),
        ModelOptions::new(),
    );
    assert_eq!(inputs[0].fingerprint(), rebuilt.fingerprint());
}

#[test]
fn static_system_sections_follow_hook_order_and_skip_internal_threads() {
    // INV-THR-2 / INV-MOD-1: static system sections are collected outside the
    // state lock in registration order for main threads and never for
    // internal/task-tagged threads.
    struct StaticHook {
        marker: &'static str,
        content: &'static str,
    }
    impl ContextHook for StaticHook {
        fn system_sections(&self, ctx: &WakeCtx) -> Vec<SystemSection> {
            if ctx.task_context.is_internal() || ctx.task_tag.is_some() {
                return Vec::new();
            }
            vec![SystemSection::new(
                Provenance::System,
                self.marker,
                self.content,
            )]
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_response(&["main"]),
        script_response(&["internal"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks {
        context_hooks: vec![
            Arc::new(StaticHook {
                marker: "<first_static>",
                content: "first",
            }) as Arc<dyn ContextHook>,
            Arc::new(StaticHook {
                marker: "<second_static>",
                content: "second",
            }) as Arc<dyn ContextHook>,
        ],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        hooks.clone(),
    );
    let item = make_item(&host, "hello", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    assert!(host.wait_until(|_| driver.inputs().len() == 1));
    let first = &driver.inputs()[0];
    let markers: Vec<&str> = first
        .system_sections()
        .iter()
        .map(|section| section.marker.as_str())
        .collect();
    assert_eq!(markers, vec!["<first_static>", "<second_static>"]);
    assert_eq!(first.system_sections()[0].content, "first");
    assert_eq!(first.system_sections()[1].content, "second");

    let bot_id = host.ids().next_bot_id();
    let thread_id = host.ids().next_thread_id();
    let mut config = ThreadConfig::new(
        bot_id,
        thread_id,
        host.clone(),
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
    );
    config.durability = agos_thread::Durability::Ephemeral;
    config.task_tag = Some(TaskTag::new("internal/probe"));
    config.env.hooks = hooks;
    let internal = Thread::new(config);
    host.register(internal.clone());
    let item = make_item(&host, "internal task", Delivery::Steer, true);
    internal.enqueue_inbox_sync(item).expect("enqueue internal");
    assert!(host.wait_until(|_| driver.inputs().len() == 2));
    let internal_input = &driver.inputs()[1];
    assert!(internal_input.system_sections().is_empty());
}

#[test]
fn terminal_error_settles_failed_once_and_attaches_error_context_to_next_user() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error("bad_model", "boom", false)),
        script_response(&["recovered"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let first = make_item(&host, "first", Delivery::Steer, true);
    thread.enqueue_inbox_sync(first).expect("enqueue first");
    let settled = recv_timeout(&settled_rx, 5000).expect("failed settled");
    assert_eq!(settled.outcome, TurnOutcome::Failed);
    assert!(settled.final_reply_message_id.is_none());
    assert_eq!(
        thread.terminal_error().unwrap().agos_code.as_deref(),
        Some("bad_model")
    );
    assert!(
        all_events(&thread)
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelFailed(_)))
    );
    assert!(settled_rx.recv_timeout(Duration::from_millis(50)).is_err());

    let second = make_item(&host, "second", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(second.clone())
        .expect("enqueue second");
    let settled2 = recv_timeout(&settled_rx, 5000).expect("second settled");
    assert_eq!(settled2.outcome, TurnOutcome::Completed);
    assert_eq!(settled2.trigger_message_id, second.id);
    assert_eq!(observer.settled.lock().unwrap().len(), 2);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 2);
    let second_input = &inputs[1];
    let error_blocks: Vec<_> = second_input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(error_blocks.len(), 1);
    match &error_blocks[0].payload {
        SpecialPayload::ErrorContext(payload) => {
            assert_eq!(payload.agos_code.as_deref(), Some("bad_model"));
            assert!(payload.message.contains("boom"));
            assert!(!payload.retryable);
        }
        other => panic!("unexpected payload {other:?}"),
    }
    let user_pos = second_input
        .messages()
        .iter()
        .position(|message| message.item_type == Some(ItemType::User) && message.id == second.id)
        .expect("second user message");
    let error_pos = second_input
        .messages()
        .iter()
        .position(|message| {
            message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
        })
        .expect("error context message");
    assert_eq!(error_pos, user_pos + 1);
}

#[test]
fn inv_mod_4_cancel_drops_late_tool_result_and_settles_cancelled_once() {
    // INV-MOD-4: late results after cancellation are discarded.
    struct BlockingTool {
        entered_tx: Mutex<Option<Sender<()>>>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }
    impl ToolSource for BlockingTool {
        fn specs(&self, _ctx: &TaskContext) -> Vec<ToolSpec> {
            vec![ToolSpec::new("blocking", json_object(""))]
        }
        fn start(
            &self,
            _call: ToolCallRequest,
            _ctx: &TaskContext,
        ) -> Result<ToolExecution, ToolError> {
            if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let (lock, cv) = &*self.release;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
            Ok(ToolExecution::ok("late"))
        }
    }
    let (entered_tx, entered_rx) = channel();
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let tool = Arc::new(BlockingTool {
        entered_tx: Mutex::new(Some(entered_tx)),
        release: Arc::clone(&release),
    });
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "blocking", "x")]),
        script_response(&["should not run"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        tool_sources: vec![tool as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "go", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("tool entered");
    assert_eq!(thread.active_tool_count(), 1);
    thread.interrupt();
    let settled = recv_timeout(&settled_rx, 5000).expect("cancel settled");
    assert_eq!(settled.outcome, TurnOutcome::Cancelled);
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.active_tool_count(), 0);
    assert!(settled_rx.recv_timeout(Duration::from_millis(50)).is_err());
    let events_before = all_events(&thread);
    let messages_before = thread.logical_messages();
    let batch_count_before = observer.settled.lock().unwrap().len();
    let (release_lock, release_cv) = &*release;
    *release_lock.lock().unwrap() = true;
    release_cv.notify_all();
    assert!(host.wait_tasks_idle());
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(all_events(&thread), events_before);
    assert_eq!(thread.logical_messages(), messages_before);
    assert_eq!(observer.settled.lock().unwrap().len(), batch_count_before);
    assert!(
        events_before
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ExecutionInterrupted(_)))
    );
    assert!(
        !events_before
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ToolCallCompleted(_)))
    );
}

#[test]
fn inv_thr_4_lifecycle_terminate_delete_converges_idempotently() {
    // INV-THR-4: lifecycle terminate/delete converges idempotently.
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["ok"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    assert_eq!(thread.lifecycle_state(), LifecycleState::Active);
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert!(
        thread
            .chain_head()
            .is_none_or(|head| head.messages.is_empty())
    );

    thread.terminate(Some("done".to_owned()));
    assert!(
        host.wait_until(|inner| inner.threads.contains_key(thread.id())
            && thread.lifecycle_state() == LifecycleState::Terminated)
    );
    let event_count = all_events(&thread).len();
    thread.terminate(Some("again".to_owned()));
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(all_events(&thread).len(), event_count);
    assert_eq!(observer.closed.load(Ordering::SeqCst), 1);
    assert!(settled_rx.recv_timeout(Duration::from_millis(10)).is_err());

    thread.delete(Some("gone".to_owned()));
    assert!(host.wait_until(|_| thread.lifecycle_state() == LifecycleState::Deleted));
    let deleted_events = all_events(&thread);
    assert_eq!(
        deleted_events
            .iter()
            .filter(|event| matches!(event.payload, EventPayload::ThreadDeleted(_)))
            .count(),
        1
    );
    thread.delete(None);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(
        all_events(&thread)
            .iter()
            .filter(|event| matches!(event.payload, EventPayload::ThreadDeleted(_)))
            .count(),
        1
    );
    assert_eq!(observer.closed.load(Ordering::SeqCst), 1);
}

#[test]
fn inv_thr_5_gate_pending_fences_and_lane_free_behavior() {
    // INV-THR-5: gate pending occupies no lane/slot and uses fence checks.
    struct QueueGate {
        decisions: Mutex<std::collections::VecDeque<GateDecision>>,
        contexts: Mutex<Vec<PreResponseCtx>>,
    }
    impl PreResponseGate for QueueGate {
        fn prepare_turn(&self, ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            self.contexts.lock().unwrap().push(ctx.clone());
            self.decisions
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(GateDecision::Proceed)
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_response(&["first"]),
        script_response(&["second"]),
        script_response(&["third"]),
        script_response(&["fourth"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let gate_id_1 = host.ids().next_gate_id();
    let gate_id_2 = host.ids().next_gate_id();
    let gate_id_3 = host.ids().next_gate_id();
    let stale_gate = host.ids().next_gate_id();
    let gate = Arc::new(QueueGate {
        decisions: Mutex::new(
            [
                GateDecision::Pending(gate_id_1.clone()),
                GateDecision::Pending(gate_id_2.clone()),
                GateDecision::Pending(gate_id_3.clone()),
                GateDecision::Proceed,
            ]
            .into_iter()
            .collect(),
        ),
        contexts: Mutex::new(Vec::new()),
    });
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        pre_response_gates: vec![Arc::clone(&gate) as Arc<dyn PreResponseGate>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let (subscriber, batches_rx) = recording_subscriber();
    thread.subscribe(subscriber);

    let item = make_item(&host, "hi", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item.clone()).expect("enqueue");
    assert_eq!(thread.execution_phase(), ExecutionPhase::GatePending);
    assert_eq!(thread.pending_gate_id(), Some(gate_id_1.clone()));
    assert!(host.wakes().is_empty());
    assert_eq!(thread.pending_inbox().len(), 1);
    assert!(all_events(&thread).iter().all(|event| !matches!(
        event.payload,
        EventPayload::ModelRequested(_) | EventPayload::TurnStarted(_)
    )));
    // Lane remains free and gate pending creates no turn events.
    let _ = thread.capture_fork_point_via_lane();
    // Stale/unknown gate completion is ignored idempotently.
    thread.gate_complete(stale_gate, GateOutcome::Ready);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.pending_gate_id(), Some(gate_id_1.clone()));
    assert_eq!(thread.execution_phase(), ExecutionPhase::GatePending);
    assert!(settled_rx.recv_timeout(Duration::from_millis(10)).is_err());

    // Declined leaves input pending.
    thread.gate_complete(gate_id_1.clone(), GateOutcome::Declined);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.pending_inbox().len(), 1);
    assert!(host.wakes().is_empty());

    // Cancelled cleans gate and leaves input pending.
    let item2 = item.clone();
    thread
        .enqueue_inbox_sync(item2)
        .expect("idempotent enqueue");
    // Existing item is already pending; trigger gate by re-enqueueing a new input.
    let next = make_item(&host, "next", Delivery::Steer, true);
    thread.enqueue_inbox_sync(next).expect("enqueue next");
    assert_eq!(thread.pending_gate_id(), Some(gate_id_2.clone()));
    thread.gate_complete(gate_id_2.clone(), GateOutcome::Cancelled);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_inbox().len(), 2);
    // Repeat completion of the same gate is a no-op.
    thread.gate_complete(gate_id_2.clone(), GateOutcome::Ready);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.pending_inbox().len(), 2);

    // Ready proceeds and completes the root turn.
    let third = make_item(&host, "third", Delivery::Steer, true);
    thread.enqueue_inbox_sync(third).expect("enqueue third");
    assert_eq!(thread.pending_gate_id(), Some(gate_id_3.clone()));
    thread.gate_complete(gate_id_3.clone(), GateOutcome::Ready);
    let settled = recv_timeout(&settled_rx, 5000).expect("settled after gate ready");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert!(host.wake_count() >= 1);
    assert!(
        all_events(&thread)
            .iter()
            .any(|event| matches!(event.payload, EventPayload::InboxDelivered(_)))
    );
    assert_eq!(gate.contexts.lock().unwrap().len(), 3);
    let _ = batches_rx;
}

#[test]
fn inv_thr_5_gate_cleared_by_interrupt_and_delete() {
    // INV-THR-5: interrupt/delete clears pending gate.
    struct PendingGate(GateId);
    impl PreResponseGate for PendingGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            GateDecision::Pending(self.0.clone())
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["never"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let gate_id = host.ids().next_gate_id();
    let hooks = ThreadHooks {
        pre_response_gates: vec![Arc::new(PendingGate(gate_id)) as Arc<dyn PreResponseGate>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "a", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    assert_eq!(thread.execution_phase(), ExecutionPhase::GatePending);
    thread.interrupt();
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.pending_inbox().len(), 1);

    let item2 = make_item(&host, "b", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item2).expect("enqueue b");
    assert_eq!(thread.execution_phase(), ExecutionPhase::GatePending);
    thread.delete(Some("closed".to_owned()));
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.lifecycle_state(), LifecycleState::Deleted);
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
}

#[test]
fn inv_thr_1_lane_serializes_commands_while_gate_is_running() {
    // INV-THR-1: same-thread commands are serialized on the lane.
    struct BlockingGate {
        entered_tx: Mutex<Option<Sender<()>>>,
        release_rx: Mutex<Receiver<()>>,
    }
    impl PreResponseGate for BlockingGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let _ = self.release_rx.lock().unwrap().recv();
            GateDecision::Proceed
        }
    }
    let (entered_tx, entered_rx) = channel();
    let (release_tx, release_rx) = channel();
    let gate = Arc::new(BlockingGate {
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(release_rx),
    });
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["done"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks {
        pre_response_gates: vec![gate as Arc<dyn PreResponseGate>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "go", Delivery::Steer, true);
    let (enq_tx, enq_rx) = sync_channel(1);
    let thread_clone = Arc::clone(&thread);
    host.spawn_task(Box::new(move || {
        let result = thread_clone.enqueue_inbox_sync(item);
        let _ = enq_tx.send(result.is_ok());
    }));
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("gate entered");
    let (capture_tx, capture_rx) = sync_channel(1);
    thread.submit_command(ThreadCommand::CaptureForkPoint { reply: capture_tx });
    assert!(capture_rx.try_recv().is_err());
    release_tx.send(()).unwrap();
    assert!(capture_rx.recv_timeout(Duration::from_secs(5)).is_ok());
    assert!(enq_rx.recv_timeout(Duration::from_secs(5)).unwrap());
}

#[test]
fn inv_thr_1_cross_thread_model_calls_are_parallel() {
    struct BarrierState {
        entered: usize,
        total: usize,
    }
    struct ParallelDriver {
        state: Arc<(Mutex<BarrierState>, Condvar)>,
    }
    struct SingleStream {
        step: usize,
    }
    impl ModelStream for SingleStream {
        fn next_event(&mut self) -> Option<ModelEvent> {
            self.step += 1;
            match self.step {
                1 => Some(ModelEvent::TextDelta {
                    delta: "ok".to_owned(),
                }),
                2 => Some(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                }),
                _ => None,
            }
        }
    }
    impl ModelDriver for ParallelDriver {
        fn driver_name(&self) -> &str {
            "parallel"
        }
        fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
            let (lock, cv) = &*self.state;
            let mut state = lock.lock().unwrap();
            state.entered += 1;
            cv.notify_all();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while state.entered < state.total {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    return Err(ModelError::failed("threads did not run in parallel"));
                }
                let (guard, _) = cv.wait_timeout(state, remaining).unwrap();
                state = guard;
            }
            Ok(Box::new(SingleStream { step: 0 }))
        }
    }
    let driver: Arc<dyn ModelDriver> = Arc::new(ParallelDriver {
        state: Arc::new((
            Mutex::new(BarrierState {
                entered: 0,
                total: 2,
            }),
            Condvar::new(),
        )),
    });
    let host = TestHost::new(Arc::clone(&driver));
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread_a = make_root_thread(&host, Arc::clone(&driver), hooks.clone());
    let thread_b = make_root_thread(&host, Arc::clone(&driver), hooks);
    let item_a = make_item(&host, "a", Delivery::Steer, true);
    let item_b = make_item(&host, "b", Delivery::Steer, true);
    thread_a.enqueue_inbox_sync(item_a).expect("enqueue a");
    thread_b.enqueue_inbox_sync(item_b).expect("enqueue b");
    let first = recv_timeout(&settled_rx, 5000).expect("first settled");
    let second = recv_timeout(&settled_rx, 5000).expect("second settled");
    assert_eq!(first.outcome, TurnOutcome::Completed);
    assert_eq!(second.outcome, TurnOutcome::Completed);
}

#[test]
fn inv_thr_1_step_tools_run_in_parallel_and_failures_do_not_crash() {
    struct ParallelToolState {
        entered: usize,
        total: usize,
    }
    let state = Arc::new((
        Mutex::new(ParallelToolState {
            entered: 0,
            total: 2,
        }),
        Condvar::new(),
    ));
    let state_clone = Arc::clone(&state);
    let source = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(move |call: ToolCallRequest, _ctx: &TaskContext| {
            let text = input_text(&call.input);
            if text == "fail" {
                return Err(ToolError::new("boom").with_code("bad_tool"));
            }
            let (lock, cv) = &*state_clone;
            let mut state = lock.lock().unwrap();
            state.entered += 1;
            cv.notify_all();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while state.entered < state.total {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    return Err(ToolError::new("tools did not run in parallel"));
                }
                let (guard, _) = cv.wait_timeout(state, remaining).unwrap();
                state = guard;
            }
            Ok(ToolExecution::ok(text))
        }),
    );
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "echo", "a"), tool_delta(1, "echo", "b")]),
        script_response(&["final"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        tool_sources: vec![source as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "go", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(settled.tool_call_ids.len(), 2);
    assert_eq!(settled.turn_ids.len(), 2);
    assert_eq!(state.0.lock().unwrap().entered, 2);
    assert_eq!(driver.inputs().len(), 2);
    let events = all_events(&thread);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.payload, EventPayload::ToolCallCompleted(_)))
            .count(),
        2
    );

    // Tool failure is reported as a tool result and does not crash the thread.
    let fail_driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![
            tool_delta(0, "echo", "fail"),
            tool_delta(1, "echo", "ok"),
        ]),
        script_response(&["recovered"]),
    ]));
    let fail_host = TestHost::new(Arc::clone(&fail_driver) as Arc<dyn ModelDriver>);
    let (fail_observer, fail_settled_rx) = settled_observer();
    let fail_state = Arc::new((
        Mutex::new(ParallelToolState {
            entered: 0,
            total: 1,
        }),
        Condvar::new(),
    ));
    let fail_source = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(move |call: ToolCallRequest, _ctx: &TaskContext| {
            let text = input_text(&call.input);
            if text == "fail" {
                return Err(ToolError::new("boom").with_code("bad_tool"));
            }
            Ok(ToolExecution::ok(text))
        }),
    );
    let fail_hooks = ThreadHooks {
        tool_sources: vec![fail_source as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&fail_observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let fail_thread = make_root_thread(
        &fail_host,
        Arc::clone(&fail_driver) as Arc<dyn ModelDriver>,
        fail_hooks,
    );
    let fail_item = make_item(&fail_host, "go", Delivery::Steer, true);
    fail_thread.enqueue_inbox_sync(fail_item).expect("enqueue");
    let fail_settled = recv_timeout(&fail_settled_rx, 5000).expect("fail settled");
    assert_eq!(fail_settled.outcome, TurnOutcome::Completed);
    let fail_events = all_events(&fail_thread);
    assert!(
        fail_events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ToolCallFailed(_)))
    );
    let messages = fail_thread.logical_messages();
    assert!(messages.iter().any(|message| {
        message.source
            == (MessageSource::Tool {
                name: "echo".to_owned(),
            })
            && message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::ToolResult { is_error: true, .. }))
    }));
    let _ = fail_state;
}

#[test]
fn tool_policy_authorizes_dispatch_without_hiding_visible_specs() {
    let called_blocked = Arc::new(AtomicUsize::new(0));
    let called_echo = Arc::new(AtomicUsize::new(0));
    let blocked_counter = Arc::clone(&called_blocked);
    let echo_counter = Arc::clone(&called_echo);
    let source = FnToolSource::new(
        vec![
            ToolSpec::new("echo", json_object("")),
            ToolSpec::new("blocked", json_object("")),
        ],
        Arc::new(move |call: ToolCallRequest, _ctx: &TaskContext| {
            if call.tool_name.as_str() == "blocked" {
                blocked_counter.fetch_add(1, Ordering::SeqCst);
            } else {
                echo_counter.fetch_add(1, Ordering::SeqCst);
            }
            Ok(ToolExecution::ok(input_text(&call.input)))
        }),
    );
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![
            tool_delta(0, "echo", "ok"),
            tool_delta(1, "blocked", "nope"),
        ]),
        script_response(&["done"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let mut hooks = ThreadHooks {
        tool_sources: vec![source as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let _ = &mut hooks;
    let item = make_item(&host, "go", Delivery::Steer, true);
    let bot_id = host.ids().next_bot_id();
    let thread_id = host.ids().next_thread_id();
    let mut config = ThreadConfig::new(
        bot_id,
        thread_id,
        host.clone(),
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
    );
    config.env.hooks = hooks;
    config.tool_policy = ToolPolicy::Allow(["echo".into()].into_iter().collect());
    let thread = Thread::new_root(config);
    host.register(thread.clone());
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(called_blocked.load(Ordering::SeqCst), 0);
    assert_eq!(called_echo.load(Ordering::SeqCst), 1);
    let inputs = driver.inputs();
    let tool_names: Vec<String> = inputs[0].tool_names();
    assert_eq!(tool_names, vec!["blocked".to_owned(), "echo".to_owned()]);
    let permission_blocks: Vec<_> = inputs[0]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::ToolPermissions => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(permission_blocks.len(), 1);
    assert_eq!(permission_blocks[0].marker, TOOL_PERMISSION_MARKER);
    match &permission_blocks[0].payload {
        SpecialPayload::ToolPermissions(payload) => {
            assert!(payload.message.contains("allowed tools: echo"));
            assert!(payload.message.contains("forbidden tools: blocked"));
        }
        other => panic!("unexpected payload {other:?}"),
    }
    let result_text = thread
        .logical_messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                content, is_error, ..
            } if *is_error => Some(content.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(result_text.contains("forbidden"), "{result_text}");
    assert!(result_text.contains("allowed tools: echo"));
}

#[test]
fn inv_thr_3_inbox_idempotency_steer_queue_boundaries_and_wake_flag() {
    // INV-THR-3: idempotent enqueue, fixed steer/queue boundaries, wake flag.
    struct BlockingTool {
        entered: Arc<(Mutex<bool>, Condvar)>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }
    impl ToolSource for BlockingTool {
        fn specs(&self, _ctx: &TaskContext) -> Vec<ToolSpec> {
            vec![ToolSpec::new("gate_tool", json_object(""))]
        }
        fn start(
            &self,
            _call: ToolCallRequest,
            _ctx: &TaskContext,
        ) -> Result<ToolExecution, ToolError> {
            let (entered_lock, entered_cv) = &*self.entered;
            *entered_lock.lock().unwrap() = true;
            entered_cv.notify_all();
            let (release_lock, release_cv) = &*self.release;
            let mut released = release_lock.lock().unwrap();
            while !*released {
                released = release_cv.wait(released).unwrap();
            }
            Ok(ToolExecution::ok("gate"))
        }
    }
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let tool = Arc::new(BlockingTool {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "gate_tool", "x")]),
        script_response(&["root1"]),
        script_response(&["root2"]),
        script_response(&["root3"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        tool_sources: vec![tool as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let (subscriber, batches_rx) = recording_subscriber();
    thread.subscribe(subscriber);

    let trigger = make_item(&host, "trigger", Delivery::Steer, true);
    // Enqueue same item twice: second returns existing without a new event.
    let stored = thread
        .enqueue_inbox_sync(trigger.clone())
        .expect("enqueue trigger");
    assert_eq!(stored.id, trigger.id);
    // While working/tool-running, enqueue same id again with different content -> conflict.
    let mut conflicting = trigger.clone();
    conflicting.content = vec![ContentBlock::text("different", Provenance::User)];
    assert_eq!(
        thread.enqueue_inbox_sync(conflicting),
        Err(InboxError::Conflict)
    );

    let (entered_lock, entered_cv) = &*entered;
    let mut entered_flag = entered_lock.lock().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !*entered_flag {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(!remaining.is_zero());
        let (guard, _) = entered_cv.wait_timeout(entered_flag, remaining).unwrap();
        entered_flag = guard;
    }
    drop(entered_flag);

    let steer_a = make_item(&host, "steer-a", Delivery::Steer, true);
    let steer_b = make_item(&host, "steer-b", Delivery::Steer, true);
    let queue_a = make_item(&host, "queue-a", Delivery::Queue, true);
    let queue_b = make_item(&host, "queue-b", Delivery::Queue, true);
    // Same id again for a queued item returns the existing item and no new event.
    assert!(thread.enqueue_inbox_sync(steer_a.clone()).is_ok());
    assert_eq!(
        thread.enqueue_inbox_sync(steer_a.clone()).unwrap().id,
        steer_a.id
    );
    let steer_a_enqueued = all_events(&thread)
        .iter()
        .filter(|event| {
            matches!(
                &event.payload,
                EventPayload::InboxEnqueued(payload) if payload.item.id == steer_a.id
            )
        })
        .count();
    assert_eq!(steer_a_enqueued, 1);
    thread.enqueue_inbox_sync(steer_b.clone()).expect("steer b");
    thread.enqueue_inbox_sync(queue_a.clone()).expect("queue a");
    thread.enqueue_inbox_sync(queue_b.clone()).expect("queue b");
    assert_eq!(thread.pending_inbox().len(), 4);

    // Delivery mode change only affects pending items.
    thread
        .set_delivery_sync(queue_a.id.clone(), Delivery::Queue)
        .expect("same delivery");
    let events_before_change = all_events(&thread).len();
    thread
        .set_delivery_sync(steer_b.id.clone(), Delivery::Steer)
        .expect("same delivery steer");
    assert_eq!(all_events(&thread).len(), events_before_change);
    // Cancel only pending items.
    let temp = make_item(&host, "temp", Delivery::Steer, true);
    thread.enqueue_inbox_sync(temp.clone()).expect("temp");
    thread
        .cancel_inbox_sync(temp.id.clone())
        .expect("cancel temp");
    assert_eq!(
        thread.cancel_inbox_sync(temp.id.clone()),
        Err(InboxError::Conflict)
    );
    assert_eq!(
        thread.set_delivery_sync(temp.id.clone(), Delivery::Queue),
        Err(InboxError::Conflict)
    );
    assert_eq!(
        thread.cancel_inbox_sync(host.ids().next_message_id()),
        Err(InboxError::Conflict)
    );

    // Release tool: step boundary delivers all pending steers as one batch, queue stays pending.
    let (release_lock, release_cv) = &*release;
    *release_lock.lock().unwrap() = true;
    release_cv.notify_all();
    let settled1 = recv_timeout(&settled_rx, 5000).expect("root1 settled");
    assert_eq!(settled1.outcome, TurnOutcome::Completed);
    let settled2 = recv_timeout(&settled_rx, 5000).expect("root2 settled");
    let settled3 = recv_timeout(&settled_rx, 5000).expect("root3 settled");
    assert_eq!(settled2.outcome, TurnOutcome::Completed);
    assert_eq!(settled3.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 4);
    let first_input_ids: Vec<MessageId> = inputs[0]
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    assert!(!first_input_ids.contains(&steer_a.id));
    let second_input_ids: Vec<MessageId> = inputs[1]
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    assert!(second_input_ids.contains(&steer_a.id));
    assert!(second_input_ids.contains(&steer_b.id));
    assert!(!second_input_ids.contains(&queue_a.id));
    assert!(!second_input_ids.contains(&queue_b.id));
    // Root2 delivers queue_a, root3 delivers queue_b.
    let third_input_ids: Vec<MessageId> = inputs[2]
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    assert!(third_input_ids.contains(&queue_a.id));
    assert!(!third_input_ids.contains(&queue_b.id));
    let fourth_input_ids: Vec<MessageId> = inputs[3]
        .messages()
        .iter()
        .map(|message| message.id.clone())
        .collect();
    assert!(fourth_input_ids.contains(&queue_b.id));

    // Steer batch events appear in a single durable batch/segment.
    let batch = wait_for_batch(&batches_rx, |batch| {
        batch
            .events
            .iter()
            .filter(|event| matches!(event.payload, EventPayload::InboxDelivered(_)))
            .count()
            >= 2
    })
    .expect("steer batch");
    let delivered_ids: Vec<MessageId> = batch
        .events
        .iter()
        .filter_map(|event| match &event.payload {
            EventPayload::InboxDelivered(payload) => Some(payload.inbox_id.clone()),
            _ => None,
        })
        .collect();
    assert!(delivered_ids.contains(&steer_a.id));
    assert!(delivered_ids.contains(&steer_b.id));

    // wake=false does not wake or activate.
    let quiet = make_item(&host, "quiet", Delivery::Steer, false);
    let before_wakes = host.wakes().len();
    thread.enqueue_inbox_sync(quiet).expect("quiet");
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.pending_inbox().len(), 1);
    assert_eq!(host.wakes().len(), before_wakes);
}

#[test]
fn retryable_model_failure_emits_zero_events_and_retries_without_rerunning_tools() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error("rate_limited", "later", true)),
        script_response(&["ok"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "retry", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    assert!(host.wait_for_retries(1));
    let events_during_retry = all_events(&thread);
    assert!(events_during_retry.iter().all(|event| !matches!(
        event.payload,
        EventPayload::ModelRequested(_)
            | EventPayload::ModelFailed(_)
            | EventPayload::TurnFailed(_)
    )));
    assert!(settled_rx.recv_timeout(Duration::from_millis(20)).is_err());
    thread.submit_command(ThreadCommand::RetryDue);
    let settled = recv_timeout(&settled_rx, 5000).expect("settled after retry");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(observer.settled.lock().unwrap().len(), 1);
    let events = all_events(&thread);
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelRequested(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event.payload, EventPayload::ModelResponded(_)))
    );
}

#[test]
fn budget_exhaustion_turns_into_terminal_failed_settle() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "echo", "a")]),
        script_response(&["unused"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let source = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(|call: ToolCallRequest, _ctx: &TaskContext| {
            Ok(ToolExecution::ok(input_text(&call.input)))
        }),
    );
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        tool_sources: vec![source as Arc<dyn ToolSource>],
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
    config.budgets.max_model_calls = Some(1);
    let thread = Thread::new_root(config);
    host.register(thread.clone());
    let item = make_item(&host, "go", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("budget settled");
    assert_eq!(settled.outcome, TurnOutcome::Failed);
    assert_eq!(driver.inputs().len(), 1);
    let events = all_events(&thread);
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ModelFailed(payload) if payload.error.agos_code.as_deref() == Some("budget_exceeded")
    )));
    assert_eq!(observer.settled.lock().unwrap().len(), 1);
}

#[test]
fn subscriber_receives_batches_and_async_delivery_is_single_flight() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_response(&["a"]),
        script_response(&["b"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks::default();
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let (subscriber, rx) = recording_subscriber();
    let sub_id = thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    assert_eq!(thread.subscriber_count(), 1);
    let item = make_item(&host, "one", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let batch = wait_for_batch(&rx, |batch| batch.is_durable()).expect("durable batch");
    assert_eq!(batch.thread_id, *thread.id());
    assert!(subscriber.published.load(Ordering::SeqCst) >= 1);
    assert!(thread.unsubscribe(&sub_id));
    assert!(!thread.unsubscribe(&sub_id));
    assert_eq!(thread.subscriber_count(), 0);
    let _ = host.wait_tasks_idle();
}

#[test]
fn multi_block_response_text_and_tool_call_blocks_roundtrip() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::Response {
            text_chunks: vec!["pre".to_owned()],
            reasoning_deltas: Vec::new(),
            tool_call_deltas: vec![tool_delta(0, "echo", "x")],
            finish_reason: FinishReason::ToolCalls,
            usage: None,
        }),
        script_response(&["post"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let source = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object(""))],
        Arc::new(|call: ToolCallRequest, _ctx: &TaskContext| {
            Ok(ToolExecution::ok(input_text(&call.input)))
        }),
    );
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        tool_sources: vec![source as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "go", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    let messages = thread.logical_messages();
    let tool_reply = messages
        .iter()
        .find(|message| {
            message.source == MessageSource::Model
                && message
                    .content
                    .iter()
                    .any(|block| matches!(block, ContentBlock::ToolCall { .. }))
        })
        .expect("response with tool call");
    assert!(
        tool_reply
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Text { text, .. } if text == "pre"))
    );
    assert!(
        tool_reply
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolCall { name, .. } if name == "echo"))
    );
    assert_eq!(driver.inputs().len(), 2);
}

#[test]
fn slow_subscriber_delivery_is_async_and_single_flight() {
    struct SlowState {
        started: usize,
        concurrent: usize,
        max_concurrent: usize,
        release: bool,
    }
    struct SlowSubscriber {
        state: Arc<(Mutex<SlowState>, Condvar)>,
    }
    impl ThreadSubscriber for SlowSubscriber {
        fn on_batch_published(&self, _batch: &ThreadEventBatch) {}
        fn on_delivery(&self, _delivery: &ThreadEventDelivery) {
            let (lock, cv) = &*self.state;
            let mut state = lock.lock().unwrap();
            state.started += 1;
            state.concurrent += 1;
            if state.concurrent > state.max_concurrent {
                state.max_concurrent = state.concurrent;
            }
            cv.notify_all();
            while !state.release {
                state = cv.wait(state).unwrap();
            }
            state.concurrent -= 1;
            cv.notify_all();
        }
    }
    let state = Arc::new((
        Mutex::new(SlowState {
            started: 0,
            concurrent: 0,
            max_concurrent: 0,
            release: false,
        }),
        Condvar::new(),
    ));
    let driver = RecordingDriver::new(MockScript::new(vec![]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks::default();
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread.subscribe(Arc::new(SlowSubscriber {
        state: Arc::clone(&state),
    }) as Arc<dyn ThreadSubscriber>);
    let item1 = make_item(&host, "one", Delivery::Steer, false);
    let item2 = make_item(&host, "two", Delivery::Steer, false);
    thread.enqueue_inbox_sync(item1).expect("enqueue one");
    // Wait until delivery callback started.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let (lock, cv) = &*state;
    let mut guard = lock.lock().unwrap();
    while guard.started == 0 {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(!remaining.is_zero());
        let (next, _) = cv.wait_timeout(guard, remaining).unwrap();
        guard = next;
    }
    drop(guard);
    // Publishing the second batch must not block on the slow delivery worker.
    thread.enqueue_inbox_sync(item2).expect("enqueue two");
    let (lock, cv) = &*state;
    let mut guard = lock.lock().unwrap();
    guard.release = true;
    cv.notify_all();
    drop(guard);
    assert!(host.wait_tasks_idle());
    let guard = lock.lock().unwrap();
    assert_eq!(guard.started, 2);
    assert_eq!(guard.max_concurrent, 1);
}

#[test]
fn interrupt_records_error_context_for_next_user_projection() {
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error("retryable", "later", true)),
        script_response(&["ok"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread
        .enqueue_inbox_sync(make_item(&host, "first", Delivery::Steer, true))
        .expect("enqueue first");
    assert!(host.wait_for_retries(1));
    thread.interrupt();
    let settled = recv_timeout(&settled_rx, 5000).expect("interrupt settled");
    assert_eq!(settled.outcome, TurnOutcome::Cancelled);
    let error = thread.terminal_error().expect("interrupted terminal error");
    assert_eq!(error.agos_code.as_deref(), Some("interrupted"));
    assert!(all_events(&thread).iter().any(|event| matches!(
        &event.payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "user"
    )));

    let second = make_item(&host, "second", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(second.clone())
        .expect("enqueue second");
    let settled2 = recv_timeout(&settled_rx, 5000).expect("second settled");
    assert_eq!(settled2.outcome, TurnOutcome::Completed);
    assert_eq!(settled2.trigger_message_id, second.id);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 2);
    assert!(inputs[1].messages().iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special)
                    if special.kind == SpecialKind::ErrorContext
                        && matches!(
                            &special.payload,
                            SpecialPayload::ErrorContext(payload)
                                if payload.message.contains("execution interrupted")
                                    && payload.agos_code.as_deref() == Some("interrupted")
                        )
            )
        })
    }));
}

#[test]
fn inv_thr_5_gate_fence_rejects_cancelled_trigger_on_ready() {
    // INV-THR-5: Ready after the reviewed trigger was cancelled must not activate
    // an unreviewed new root.
    struct QueueGate {
        decisions: Mutex<std::collections::VecDeque<GateDecision>>,
    }
    impl PreResponseGate for QueueGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            self.decisions
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(GateDecision::Proceed)
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["never"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let gate_id = host.ids().next_gate_id();
    let gate = Arc::new(QueueGate {
        decisions: Mutex::new(
            [GateDecision::Pending(gate_id.clone())]
                .into_iter()
                .collect(),
        ),
    });
    let hooks = ThreadHooks {
        pre_response_gates: vec![gate as Arc<dyn PreResponseGate>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let original = make_item(&host, "original", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(original.clone())
        .expect("enqueue original");
    assert_eq!(thread.execution_phase(), ExecutionPhase::GatePending);
    thread
        .cancel_inbox_sync(original.id.clone())
        .expect("cancel original");
    let replacement = make_item(&host, "replacement", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(replacement.clone())
        .expect("enqueue replacement");
    thread.gate_complete(gate_id, GateOutcome::Ready);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_inbox().len(), 1);
    assert_eq!(thread.pending_inbox()[0].id, replacement.id);
    assert!(driver.inputs().is_empty());
    assert!(host.wakes().is_empty());
    assert!(!all_events(&thread).iter().any(|event| matches!(
        event.payload,
        EventPayload::ModelRequested(_) | EventPayload::TurnStarted(_)
    )));
}

#[test]
fn inv_thr_5_gate_fence_rejects_replaced_trigger_on_ready() {
    // INV-THR-5: Ready after trigger batch selection changed must not activate
    // an unreviewed new root.
    struct QueueGate {
        decisions: Mutex<std::collections::VecDeque<GateDecision>>,
    }
    impl PreResponseGate for QueueGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            self.decisions
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(GateDecision::Proceed)
        }
    }
    let driver = RecordingDriver::new(MockScript::new(vec![script_response(&["never"])]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let gate_id = host.ids().next_gate_id();
    let gate = Arc::new(QueueGate {
        decisions: Mutex::new(
            [GateDecision::Pending(gate_id.clone())]
                .into_iter()
                .collect(),
        ),
    });
    let hooks = ThreadHooks {
        pre_response_gates: vec![gate as Arc<dyn PreResponseGate>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let original = make_item(&host, "queued-trigger", Delivery::Queue, true);
    thread
        .enqueue_inbox_sync(original.clone())
        .expect("enqueue original");
    assert_eq!(thread.execution_phase(), ExecutionPhase::GatePending);
    let steer = make_item(&host, "new-steer", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(steer.clone())
        .expect("enqueue steer");
    thread.gate_complete(gate_id, GateOutcome::Ready);
    let _ = thread.capture_fork_point_via_lane();
    assert_eq!(thread.pending_gate_id(), None);
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(thread.pending_inbox().len(), 2);
    assert!(driver.inputs().is_empty());
    assert!(host.wakes().is_empty());
}

// Small helper extension used by tests above.
trait HostExt {
    fn wake_count(&self) -> usize;
}
impl HostExt for TestHost {
    fn wake_count(&self) -> usize {
        self.wakes().len()
    }
}

#[test]
fn inv_thr_10_inbox_rejects_invalid_special_block_before_delivery() {
    let driver = RecordingDriver::new(MockScript::new(vec![]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        ThreadHooks::default(),
    );
    let valid_block = agos_domain::SpecialBlock::new(
        agos_domain::SpecialPayload::ToolUnavailable(agos_domain::ToolUnavailablePayload {
            status: agos_domain::ToolUnavailableStatus::Unavailable,
            message: agos_model::TOOL_UNAVAILABLE_MESSAGE.to_owned(),
            tools: vec!["missing".to_owned()],
        }),
        Provenance::System,
    )
    .expect("valid block");
    // A user inbox item cannot carry a special block even with valid block payload.
    let item = InboxItem::new(
        host.ids().next_message_id(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        vec![ContentBlock::special(valid_block)],
        "forged",
        Timestamp::from_unix_millis(1),
    );
    assert_eq!(thread.enqueue_inbox_sync(item), Err(InboxError::Conflict));
    assert!(thread.logical_messages().is_empty());
    assert!(thread.pending_inbox().is_empty());
}

#[test]
fn inv_thr_10_error_context_marker_sanitized_only_after_next_user() {
    // INV-THR-10 / INV-MOD-6: terminal error text with outer markers is
    // escaped; ErrorContext is appended only after the next user message,
    // exactly once, and never duplicated by later users.
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error(
            "bad_model",
            "<agos_error_context> boom <agos_job_notification>",
            false,
        )),
        script_response(&["recovered"]),
        script_response(&["third"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread
        .enqueue_inbox_sync(make_item(&host, "first", Delivery::Steer, true))
        .expect("enqueue first");
    let settled = recv_timeout(&settled_rx, 5000).expect("failed settled");
    assert_eq!(settled.outcome, TurnOutcome::Failed);
    // No following user: pending terminal error is not injected or appended.
    assert!(!thread.logical_messages().iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
    }));

    let second = make_item(&host, "second", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(second.clone())
        .expect("enqueue second");
    let settled2 = recv_timeout(&settled_rx, 5000).expect("second settled");
    assert_eq!(settled2.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 2);
    let error_blocks: Vec<_> = inputs[1]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(error_blocks.len(), 1);
    let SpecialPayload::ErrorContext(payload) = &error_blocks[0].payload else {
        panic!("expected ErrorContext");
    };
    assert!(!payload.message.contains("<agos_error_context>"));
    assert!(payload.message.contains("&lt;agos_error_context&gt;"));
    assert!(payload.message.contains("&lt;agos_job_notification&gt;"));
    let rendered = agos_model::render_special(error_blocks[0]).expect("render error context");
    assert_eq!(rendered.matches("<agos_error_context>").count(), 1);
    let user_pos = inputs[1]
        .messages()
        .iter()
        .position(|message| message.item_type == Some(ItemType::User) && message.id == second.id)
        .expect("second user");
    let error_pos = inputs[1]
        .messages()
        .iter()
        .position(|message| {
            message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
        })
        .expect("error context");
    assert_eq!(error_pos, user_pos + 1);

    // A later user does not get a duplicate ErrorContext block.
    let third = make_item(&host, "third", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(third.clone())
        .expect("enqueue third");
    let settled3 = recv_timeout(&settled_rx, 5000).expect("third settled");
    assert_eq!(settled3.outcome, TurnOutcome::Completed);
    assert_eq!(
        thread
            .logical_messages()
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
            .count(),
        1
    );
    let inputs = driver.inputs();
    let error_positions: Vec<usize> = inputs[2]
        .messages()
        .iter()
        .enumerate()
        .filter_map(|(index, message)| {
            message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
                .then_some(index)
        })
        .collect();
    assert_eq!(error_positions.len(), 1);
    let third_pos = inputs[2]
        .messages()
        .iter()
        .position(|message| message.id == third.id)
        .expect("third user");
    assert!(error_positions[0] < third_pos);
}

#[test]
fn inv_thr_10_error_context_not_injected_for_retryable_failure() {
    // INV-THR-10: retryable model failures retry the same turn and never set
    // or inject an ErrorContext block.
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error("rate_limited", "later", true)),
        script_response(&["ok"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread
        .enqueue_inbox_sync(make_item(&host, "retry", Delivery::Steer, true))
        .expect("enqueue");
    assert!(host.wait_for_retries(1));
    thread.submit_command(ThreadCommand::RetryDue);
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert!(!thread.logical_messages().iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
    }));
    assert!(driver.inputs().iter().all(|input| {
        input.messages().iter().all(|message| {
            message
                .content
                .iter()
                .all(|block| !matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
        })
    }));
}

#[test]
fn inv_thr_10_error_context_synthetic_does_not_consume_and_latest_error_wins() {
    // INV-THR-10: synthetic inputs do not consume the pending terminal error;
    // a later terminal error replaces earlier pending errors and only the
    // latest is attached once to the next user delivery.
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error(
            "bad_one",
            "<agos_error_context> first",
            false,
        )),
        MockStep::new(MockOutcome::error(
            "bad_two",
            "<agos_error_context> second",
            false,
        )),
        script_response(&["done"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread
        .enqueue_inbox_sync(make_item(&host, "first", Delivery::Steer, true))
        .expect("enqueue first");
    let settled1 = recv_timeout(&settled_rx, 5000).expect("first failed");
    assert_eq!(settled1.outcome, TurnOutcome::Failed);

    let synthetic = InboxItem::from_parts(
        host.ids().next_message_id(),
        ItemType::Synthetic,
        Delivery::Steer,
        true,
        MessageSource::System,
        vec![ContentBlock::text("synthetic note", Provenance::System)],
        "synthetic-note".to_owned(),
        None,
        host.now(),
    );
    thread
        .enqueue_inbox_sync(synthetic)
        .expect("enqueue synthetic");
    let settled2 = recv_timeout(&settled_rx, 5000).expect("synthetic failed");
    assert_eq!(settled2.outcome, TurnOutcome::Failed);
    assert!(!thread.logical_messages().iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
    }));

    let last = make_item(&host, "last", Delivery::Steer, true);
    thread
        .enqueue_inbox_sync(last.clone())
        .expect("enqueue last");
    let settled3 = recv_timeout(&settled_rx, 5000).expect("last settled");
    assert_eq!(settled3.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    let error_blocks: Vec<_> = inputs[2]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(error_blocks.len(), 1);
    let SpecialPayload::ErrorContext(payload) = &error_blocks[0].payload else {
        panic!("expected ErrorContext");
    };
    assert_eq!(payload.agos_code.as_deref(), Some("bad_two"));
    assert!(payload.message.contains("second"));
    assert!(!payload.message.contains("first"));
    assert_eq!(
        thread
            .logical_messages()
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
            .count(),
        1
    );
}

#[test]
fn inv_thr_10_error_context_not_inherited_or_duplicated_by_fork() {
    // INV-THR-10: fork does not copy or re-inject the source's pending
    // terminal error; source still receives its single ErrorContext.
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error("bad_model", "source failure", false)),
        script_response(&["fork ok"]),
        script_response(&["source ok"]),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let source = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    source
        .enqueue_inbox_sync(make_item(&host, "source first", Delivery::Steer, true))
        .expect("enqueue source");
    let settled = recv_timeout(&settled_rx, 5000).expect("source failed");
    assert_eq!(settled.outcome, TurnOutcome::Failed);

    let point = source.capture_fork_point_via_lane();
    let fork_id = host
        .fork_from_point(point, ForkOptions::default())
        .expect("fork");
    let fork = host.get_thread(&fork_id).expect("fork registered");
    fork.enqueue_inbox_sync(make_item(&host, "fork question", Delivery::Steer, true))
        .expect("enqueue fork");
    assert!(host.wait_until(|_| {
        fork.logical_messages()
            .iter()
            .any(|message| message.source == MessageSource::Model)
    }));
    assert!(!fork.logical_messages().iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
    }));

    source
        .enqueue_inbox_sync(make_item(&host, "source second", Delivery::Steer, true))
        .expect("enqueue source second");
    let settled2 = recv_timeout(&settled_rx, 5000).expect("source second settled");
    assert_eq!(settled2.outcome, TurnOutcome::Completed);
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 3);
    assert!(!inputs[1].messages().iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
    }));
    let source_error_blocks = inputs[2]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext))
        .count();
    assert_eq!(source_error_blocks, 1);
}
