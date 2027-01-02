//! Observation same-batch matrix tests for every terminal/delivery boundary.

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use support::*;

type GatePair = (Arc<(Mutex<bool>, Condvar)>, Arc<(Mutex<bool>, Condvar)>);

struct MatrixState {
    logs: Mutex<Vec<String>>,
    block_stage: Mutex<Option<ThreadHookStage>>,
    block_message_id: Mutex<Option<MessageId>>,
    gate: GatePair,
    entered: AtomicUsize,
    gate_once: AtomicBool,
    gate_id: Mutex<Option<GateId>>,
    invalid_first_owner: AtomicBool,
}

impl MatrixState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            logs: Mutex::new(Vec::new()),
            block_stage: Mutex::new(None),
            block_message_id: Mutex::new(None),
            gate: (
                Arc::new((Mutex::new(false), Condvar::new())),
                Arc::new((Mutex::new(false), Condvar::new())),
            ),
            entered: AtomicUsize::new(0),
            gate_once: AtomicBool::new(false),
            gate_id: Mutex::new(None),
            invalid_first_owner: AtomicBool::new(false),
        })
    }

    fn release(&self) {
        let (_, released) = &self.gate;
        let mut flag = released.0.lock().unwrap();
        *flag = true;
        released.1.notify_all();
    }

    fn block(&self) {
        let (entered, released) = &self.gate;
        {
            let mut flag = entered.0.lock().unwrap();
            *flag = true;
            entered.1.notify_all();
        }
        let mut flag = released.0.lock().unwrap();
        while !*flag {
            flag = released.1.wait(flag).unwrap_or_else(|e| e.into_inner());
        }
    }
}

struct MatrixRuntime {
    state: Arc<MatrixState>,
}

impl ThreadPluginRuntime for MatrixRuntime {
    fn system_sections(&self, _bot_id: &BotId) -> Vec<SystemSection> {
        Vec::new()
    }
    fn tool_sources(&self, _bot_id: &BotId) -> Vec<Arc<dyn ToolSource>> {
        Vec::new()
    }
    fn on_thread_lifecycle(
        &self,
        _event: ThreadLifecycleEvent,
        _thread: ThreadInfoView,
        _source: Option<ThreadInfoView>,
        _fork_point: Option<ForkPointView>,
        _fork_restore: Option<ForkRestore>,
    ) -> Result<(), PluginError> {
        Ok(())
    }
    fn has_registered_hook(
        &self,
        _bot_id: &BotId,
        _thread_id: &ThreadId,
        stage: ThreadHookStage,
    ) -> bool {
        matches!(
            stage,
            ThreadHookStage::FirstModelRequest
                | ThreadHookStage::PreResponseGate
                | ThreadHookStage::TurnSettled
                | ThreadHookStage::ThreadClosed
                | ThreadHookStage::InboxDelivered
        )
    }
    fn invoke_hook(
        &self,
        stage: ThreadHookStage,
        call: &ThreadHookCall<'_>,
    ) -> Vec<PluginHookResult> {
        self.state.logs.lock().unwrap().push(format!(
            "{}:{}",
            stage.as_str(),
            call.trigger_message_id
                .map(MessageId::as_str)
                .unwrap_or("-")
        ));
        if stage == ThreadHookStage::FirstModelRequest
            && self.state.invalid_first_owner.load(Ordering::SeqCst)
        {
            return vec![PluginHookResult {
                plugin_id: "bad id".to_owned(),
                outcome: HookOutcome::Empty,
                allowed_core_blocks: BTreeSet::new(),
                special_blocks: false,
                failed: false,
                diagnostic: None,
            }];
        }
        if stage == ThreadHookStage::PreResponseGate {
            let outcome = if self.state.gate_once.swap(false, Ordering::SeqCst) {
                let gate_id = self
                    .state
                    .gate_id
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("gate id configured");
                HookOutcome::Gate(PluginGateDecision::Pending(gate_id))
            } else {
                HookOutcome::Gate(PluginGateDecision::Proceed)
            };
            return vec![PluginHookResult {
                plugin_id: "probe".to_owned(),
                outcome,
                allowed_core_blocks: BTreeSet::new(),
                special_blocks: false,
                failed: false,
                diagnostic: None,
            }];
        }
        let observation = matches!(
            stage,
            ThreadHookStage::TurnSettled
                | ThreadHookStage::ThreadClosed
                | ThreadHookStage::InboxDelivered
        );
        if !observation {
            return Vec::new();
        }
        let block = *self.state.block_stage.lock().unwrap() == Some(stage);
        let message_block = stage == ThreadHookStage::InboxDelivered
            && *self.state.block_message_id.lock().unwrap() == call.trigger_message_id.cloned();
        if block || message_block {
            self.state.entered.fetch_add(1, Ordering::SeqCst);
            self.state.block();
        }
        vec![PluginHookResult {
            plugin_id: "probe".to_owned(),
            outcome: HookOutcome::Observed,
            allowed_core_blocks: BTreeSet::new(),
            special_blocks: false,
            failed: false,
            diagnostic: None,
        }]
    }
}

fn matrix_hooks(state: &Arc<MatrixState>) -> ThreadHooks {
    ThreadHooks {
        plugin_runtime: Some(Arc::new(MatrixRuntime {
            state: Arc::clone(state),
        })),
        ..ThreadHooks::default()
    }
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

fn response_step(text: &str) -> MockStep {
    MockStep::new(MockOutcome::response(
        vec![text.to_owned()],
        FinishReason::Stop,
    ))
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) -> bool {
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

fn has_ledger(batch: &ThreadEventBatch, stage: CoreHookStage) -> bool {
    batch.events.iter().any(|event| {
        matches!(
            &event.payload,
            EventPayload::ThreadHookExecuted(record) if record.stage == stage
        )
    })
}

fn has_event(batch: &ThreadEventBatch, predicate: impl Fn(&EventPayload) -> bool) -> bool {
    batch.events.iter().any(|event| predicate(&event.payload))
}

fn has_ledger_scope(batch: &ThreadEventBatch, stage: CoreHookStage, target: &MessageId) -> bool {
    batch.events.iter().any(|event| {
        matches!(
            &event.payload,
            EventPayload::ThreadHookExecuted(record)
                if record.stage == stage
                    && record.scope
                        == CoreHookScope::Message {
                            message_id: target.clone()
                        }
        )
    })
}

fn batches(subscriber: &Arc<RecordingSubscriber>) -> Vec<ThreadEventBatch> {
    subscriber.batches.lock().unwrap().clone()
}

fn wait_for_batch(
    subscriber: &Arc<RecordingSubscriber>,
    predicate: impl Fn(&ThreadEventBatch) -> bool + Copy,
) -> ThreadEventBatch {
    assert!(wait_until(Duration::from_secs(5), || {
        batches(subscriber).iter().any(&predicate)
    }));
    batches(subscriber)
        .into_iter()
        .find(|batch| predicate(batch))
        .expect("batch found")
}

fn enqueue_item(thread: &Arc<Thread>, host: &Arc<TestHost>, text: &str) {
    let item = make_item(host, text, Delivery::Steer, true);
    thread.enqueue_inbox_sync(item).expect("enqueue");
}

struct BlockingDriver {
    state: Arc<(Mutex<(bool, bool)>, Condvar)>,
}

impl BlockingDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Arc::new((Mutex::new((false, false)), Condvar::new())),
        })
    }

    fn wait_started(&self) {
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !guard.0 {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!remaining.is_zero(), "blocking driver never started");
            let (next, _) = cv.wait_timeout(guard, remaining).unwrap();
            guard = next;
        }
    }

    fn release(&self) {
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        guard.1 = true;
        cv.notify_all();
    }
}

struct BlockingStream {
    state: Arc<(Mutex<(bool, bool)>, Condvar)>,
    first: bool,
}

impl ModelStream for BlockingStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if self.first {
            self.first = false;
            let (lock, cv) = &*self.state;
            let mut guard = lock.lock().unwrap();
            guard.0 = true;
            cv.notify_all();
            while !guard.1 {
                guard = cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            return Some(ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            });
        }
        None
    }
}

impl ModelDriver for BlockingDriver {
    fn driver_name(&self) -> &str {
        "blocking"
    }
    fn model_name(&self) -> &str {
        "blocking"
    }
    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        Ok(Box::new(BlockingStream {
            state: Arc::clone(&self.state),
            first: true,
        }))
    }
}

#[test]
fn inv_plg_6_matrix_interrupt_model_failure_budget_and_fail_before_model_merge_batches() {
    // 1. interrupt active turn: ExecutionInterrupted + TurnSettled ledger same batch.
    let state = MatrixState::new();
    let driver = BlockingDriver::new();
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        matrix_hooks(&state),
    );
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    enqueue_item(&thread, &host, "interrupt me");
    driver.wait_started();
    thread.submit_command(ThreadCommand::Interrupt {
        reason: Some("stop".to_owned()),
    });
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::TurnSettled)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "stop"
    )));
    assert_eq!(
        batches(&subscriber)
            .iter()
            .filter(|batch| has_ledger(batch, CoreHookStage::TurnSettled))
            .count(),
        1
    );
    driver.release();

    // 2. budget settle: ModelFailed + TurnSettled ledger same batch.
    let state = MatrixState::new();
    let driver = RecordingDriver::new(MockScript::new(vec![]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let bot_id = host.ids().next_bot_id();
    let thread_id = host.ids().next_thread_id();
    let mut config = ThreadConfig::new(
        bot_id,
        thread_id,
        host.clone(),
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
    );
    config.budgets.max_model_calls = Some(0);
    config.env.hooks = matrix_hooks(&state);
    let thread = Thread::new_root(config);
    host.register(thread.clone());
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    enqueue_item(&thread, &host, "budget");
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::TurnSettled)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ModelFailed(_)
    )));
    assert!(driver.inputs().is_empty());

    // 3. model failure: durable ModelFailed + TurnSettled ledger same batch;
    // volatile TurnFailed follows after terminal visibility.
    let state = MatrixState::new();
    let driver = RecordingDriver::new(MockScript::new(vec![MockStep::new(MockOutcome::error(
        "failed_code",
        "boom",
        false,
    ))]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        matrix_hooks(&state),
    );
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    enqueue_item(&thread, &host, "fail");
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::TurnSettled)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ModelFailed(_)
    )));
    assert!(wait_until(Duration::from_secs(5), || {
        batches(&subscriber).iter().any(|batch| {
            has_event(batch, |payload| {
                matches!(payload, EventPayload::TurnFailed(_))
            })
        })
    }));
    let all = batches(&subscriber);
    let terminal_idx = all
        .iter()
        .position(|batch| has_ledger(batch, CoreHookStage::TurnSettled))
        .unwrap();
    let failed_idx = all
        .iter()
        .position(|batch| {
            has_event(batch, |payload| {
                matches!(payload, EventPayload::TurnFailed(_))
            })
        })
        .unwrap();
    assert!(failed_idx >= terminal_idx);

    // 4. fail-before-model: ExecutionInterrupted(core_ledger_invalid) +
    // TurnSettled ledger same batch and zero driver requests.
    let state = MatrixState::new();
    state.invalid_first_owner.store(true, Ordering::SeqCst);
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("never")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        matrix_hooks(&state),
    );
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    enqueue_item(&thread, &host, "bad ledger");
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::TurnSettled)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "core_ledger_invalid"
    )));
    assert!(driver.inputs().is_empty());
    assert_eq!(
        thread.terminal_error().and_then(|e| e.agos_code),
        Some("core_ledger_invalid".to_owned())
    );
}

fn recovery_thread(
    state: &Arc<MatrixState>,
    auto_resume: bool,
    resume_count: u32,
) -> (
    Arc<Thread>,
    Arc<TestHost>,
    Arc<RecordingSubscriber>,
    MessageId,
) {
    let driver = RecordingDriver::new(MockScript::new(vec![]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let bot_id = ids.next_bot_id();
    let trigger = ids.next_message_id();
    let mut resume_counts = BTreeMap::new();
    if resume_count > 0 {
        resume_counts.insert(trigger.clone(), resume_count);
    }
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    let message = Message::from_parts(
        trigger.clone(),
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
        Arc::from([message]),
    ));
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Active),
        head: Some(head),
        fork: None,
        pending_inbox: vec![],
        tool_calls: vec![],
        jobs: vec![],
        turns: vec![RestoredTurn {
            turn_id,
            trigger_message_id: trigger.clone(),
            reply_message_id: reply_id,
            requested: true,
            responded: false,
            failed: false,
            checkpointed: false,
            history_only: false,
        }],
        checkpoints: vec![],
        resume_counts,
        terminal_error: None,
        terminal_error_target: None,
        interrupted_suspended: false,
        steer_changed_inbox_ids: vec![],
        auto_resume,
        core_state: CoreThreadState::new(),
        core_ledger: vec![],
    };
    let mut config = ThreadConfig::new(
        bot_id,
        thread_id,
        host.clone(),
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
    );
    config.env.hooks = matrix_hooks(state);
    let thread = Thread::restore(config, data).expect("restore");
    host.register(thread.clone());
    let (subscriber, _rx) = recording_subscriber();
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    (thread, host, subscriber, trigger)
}

#[test]
fn inv_plg_6_matrix_recovery_cancel_resume_and_resume_exhausted_merge_batches() {
    // Recovery cancel (auto_resume=false): cleanup ModelFailed + TurnSettled
    // ledger same durable batch.
    let state = MatrixState::new();
    let (thread, _host, subscriber, trigger) = recovery_thread(&state, false, 0);
    thread.recover().expect("recover cancel");
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::TurnSettled)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ModelFailed(_)
    )));
    assert_eq!(
        batches(&subscriber)
            .iter()
            .filter(|batch| has_ledger(batch, CoreHookStage::TurnSettled))
            .count(),
        1
    );
    let _ = trigger;

    // Auto-resume continuation keeps root open (no TurnSettled yet).
    let state = MatrixState::new();
    let (thread, _host, subscriber, _trigger) = recovery_thread(&state, true, 0);
    thread.recover().expect("recover resume");
    assert!(
        batches(&subscriber)
            .iter()
            .all(|batch| !has_ledger(batch, CoreHookStage::TurnSettled))
    );
    assert!(
        thread
            .core_ledger()
            .iter()
            .all(|record| record.stage != CoreHookStage::TurnSettled)
    );

    // resume_exhausted: ExecutionInterrupted(resume_exhausted) + TurnSettled
    // ledger same durable batch with Failed outcome.
    let state = MatrixState::new();
    let (thread, _host, subscriber, _trigger) = recovery_thread(&state, true, 10);
    thread.recover().expect("recover exhausted");
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::TurnSettled)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "resume_exhausted"
    )));
    assert!(
        thread
            .core_ledger()
            .iter()
            .any(|record| record.stage == CoreHookStage::TurnSettled)
    );
}

#[test]
fn inv_plg_6_matrix_root_gate_and_steer_inbox_delivery_share_batches_and_hide_until_hook_done() {
    // Root activation gate: InboxDelivered hook completes before delivery
    // batch becomes visible; message + event + ledger share one durable batch.
    let state = MatrixState::new();
    let gate_id = GateId::parse("gat_018f0000-0000-7000-8000-000000000009").unwrap();
    state.gate_once.store(true, Ordering::SeqCst);
    *state.gate_id.lock().unwrap() = Some(gate_id.clone());
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("after-gate")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        matrix_hooks(&state),
    );
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    let item = make_item(&host, "gate question", Delivery::Steer, true);
    let item_id = item.id.clone();
    thread.enqueue_inbox_sync(item).expect("enqueue");
    assert_eq!(thread.pending_gate_id(), Some(gate_id.clone()));
    *state.block_stage.lock().unwrap() = Some(ThreadHookStage::InboxDelivered);
    *state.block_message_id.lock().unwrap() = Some(item_id.clone());
    thread.submit_command(ThreadCommand::GateComplete {
        gate_id,
        outcome: GateOutcome::Ready,
    });
    assert!(wait_until(Duration::from_secs(5), || {
        state.entered.load(Ordering::SeqCst) >= 1
    }));
    assert!(batches(&subscriber).iter().all(|batch| {
        !has_event(batch, |payload| {
            matches!(
                payload,
                EventPayload::InboxDelivered(payload) if payload.inbox_id == item_id
            )
        })
    }));
    assert!(
        !thread
            .logical_messages()
            .iter()
            .any(|message| { message.id == item_id })
    );
    state.release();
    let batch = wait_for_batch(&subscriber, |batch| {
        has_event(batch, |payload| {
            matches!(
                payload,
                EventPayload::InboxDelivered(payload) if payload.inbox_id == item_id
            )
        })
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::InboxDelivered(payload) if payload.message.id == item_id
    )));
    assert!(has_ledger_scope(
        &batch,
        CoreHookStage::InboxDelivered,
        &item_id
    ));
    assert_eq!(
        batches(&subscriber)
            .iter()
            .filter(|batch| has_ledger_scope(batch, CoreHookStage::InboxDelivered, &item_id))
            .count(),
        1
    );

    // Boundary steer delivery during tool execution: InboxDelivered hook
    // completion gates visibility and shares the delivery batch.
    let state = MatrixState::new();
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "echo", "x")]),
        response_step("after-steer"),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let tool_state = Arc::new((Mutex::new((false, false)), Condvar::new()));
    let handler_state = Arc::clone(&tool_state);
    let tool = FnToolSource::new(
        vec![ToolSpec::new("echo", json_object("q"))],
        Arc::new(move |_call, _ctx| {
            let (lock, cv) = &*handler_state;
            let mut guard = lock.lock().unwrap();
            guard.0 = true;
            cv.notify_all();
            while !guard.1 {
                guard = cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            Ok(ToolExecution::ok("tool-result"))
        }),
    );
    let mut hooks = matrix_hooks(&state);
    hooks.tool_sources = vec![tool as Arc<dyn ToolSource>];
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    enqueue_item(&thread, &host, "initial");
    {
        let (lock, cv) = &*tool_state;
        let mut guard = lock.lock().unwrap();
        while !guard.0 {
            guard = cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }
    let steer = make_item(&host, "steer now", Delivery::Steer, false);
    let steer_id = steer.id.clone();
    thread.enqueue_inbox_sync(steer).expect("enqueue steer");
    *state.block_stage.lock().unwrap() = Some(ThreadHookStage::InboxDelivered);
    *state.block_message_id.lock().unwrap() = Some(steer_id.clone());
    {
        let (lock, cv) = &*tool_state;
        let mut guard = lock.lock().unwrap();
        guard.1 = true;
        cv.notify_all();
    }
    assert!(wait_until(Duration::from_secs(5), || {
        state.entered.load(Ordering::SeqCst) >= 1
    }));
    assert!(batches(&subscriber).iter().all(|batch| {
        !has_event(batch, |payload| {
            matches!(
                payload,
                EventPayload::InboxDelivered(payload) if payload.inbox_id == steer_id
            )
        })
    }));
    assert!(
        !thread
            .logical_messages()
            .iter()
            .any(|message| message.id == steer_id)
    );
    state.release();
    let batch = wait_for_batch(&subscriber, |batch| {
        has_event(batch, |payload| {
            matches!(
                payload,
                EventPayload::InboxDelivered(payload) if payload.inbox_id == steer_id
            )
        })
    });
    assert!(has_ledger_scope(
        &batch,
        CoreHookStage::InboxDelivered,
        &steer_id
    ));
    assert_eq!(
        batches(&subscriber)
            .iter()
            .filter(|batch| has_ledger_scope(batch, CoreHookStage::InboxDelivered, &steer_id))
            .count(),
        1
    );
}

#[test]
fn inv_plg_6_matrix_delete_tombstone_merges_thread_deleted_and_closed_ledger() {
    let state = MatrixState::new();
    let driver = RecordingDriver::new(MockScript::new(vec![]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        matrix_hooks(&state),
    );
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    thread.delete_tombstone_and_wait(Some("bot deleted".to_owned()));
    let batch = wait_for_batch(&subscriber, |batch| {
        has_ledger(batch, CoreHookStage::ThreadClosed)
    });
    assert!(has_event(&batch, |payload| matches!(
        payload,
        EventPayload::ThreadDeleted(_)
    )));
    assert_eq!(
        batches(&subscriber)
            .iter()
            .filter(|batch| has_ledger(batch, CoreHookStage::ThreadClosed))
            .count(),
        1
    );
    assert!(
        thread
            .core_ledger()
            .iter()
            .any(|record| record.stage == CoreHookStage::ThreadClosed)
    );
}
