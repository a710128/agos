//! Thread observation-same-batch and legacy proposal tests (INV-PLG-6).

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use support::*;

type GatePair = (Arc<(Mutex<bool>, Condvar)>, Arc<(Mutex<bool>, Condvar)>);

struct ObservationState {
    block_stage: Mutex<Option<ThreadHookStage>>,
    gate: GatePair,
    entered: AtomicUsize,
    released: AtomicUsize,
    logs: Mutex<Vec<String>>,
}

impl ObservationState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            block_stage: Mutex::new(None),
            gate: (
                Arc::new((Mutex::new(false), Condvar::new())),
                Arc::new((Mutex::new(false), Condvar::new())),
            ),
            entered: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
            logs: Mutex::new(Vec::new()),
        })
    }

    fn release(&self) {
        let (_, released) = &self.gate;
        let mut flag = released.0.lock().unwrap();
        *flag = true;
        released.1.notify_all();
    }

    fn block_until(&self, _stage: ThreadHookStage) {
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

struct ObservationRuntime {
    state: Arc<ObservationState>,
}

impl ThreadPluginRuntime for ObservationRuntime {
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
            ThreadHookStage::TurnSettled
                | ThreadHookStage::ThreadClosed
                | ThreadHookStage::InboxDelivered
        )
    }
    fn invoke_hook(
        &self,
        stage: ThreadHookStage,
        _call: &ThreadHookCall<'_>,
    ) -> Vec<PluginHookResult> {
        self.state
            .logs
            .lock()
            .unwrap()
            .push(stage.as_str().to_owned());
        let observation = matches!(
            stage,
            ThreadHookStage::TurnSettled
                | ThreadHookStage::ThreadClosed
                | ThreadHookStage::InboxDelivered
        );
        if !observation {
            return Vec::new();
        }
        if *self.state.block_stage.lock().unwrap() == Some(stage) {
            self.state.entered.fetch_add(1, Ordering::SeqCst);
            self.state.block_until(stage);
            self.state.released.fetch_add(1, Ordering::SeqCst);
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

fn response_step(text: &str) -> MockStep {
    MockStep::new(MockOutcome::response(
        vec![text.to_owned()],
        FinishReason::Stop,
    ))
}

fn observation_hooks(state: &Arc<ObservationState>) -> ThreadHooks {
    ThreadHooks {
        plugin_runtime: Some(Arc::new(ObservationRuntime {
            state: Arc::clone(state),
        })),
        ..ThreadHooks::default()
    }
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

fn wait_entered(state: &ObservationState) -> bool {
    wait_until(Duration::from_secs(5), || {
        state.entered.load(Ordering::SeqCst) > 0
    })
}

fn wait_released(state: &ObservationState) -> bool {
    wait_until(Duration::from_secs(5), || {
        state.released.load(Ordering::SeqCst) > 0
    })
}

fn batch_has_turn_settled_ledger(batch: &ThreadEventBatch) -> bool {
    batch.events.iter().any(|event| {
        matches!(
            &event.payload,
            EventPayload::ThreadHookExecuted(record)
                if record.stage == CoreHookStage::TurnSettled
        )
    })
}

fn batch_has_thread_closed_ledger(batch: &ThreadEventBatch) -> bool {
    batch.events.iter().any(|event| {
        matches!(
            &event.payload,
            EventPayload::ThreadHookExecuted(record)
                if record.stage == CoreHookStage::ThreadClosed
        )
    })
}

fn batch_has_terminal(batch: &ThreadEventBatch) -> bool {
    batch.events.iter().any(|event| {
        matches!(
            &event.payload,
            EventPayload::ThreadTerminated(_) | EventPayload::ThreadDeleted(_)
        )
    })
}

#[test]
fn inv_plg_6_inv_thr_6_turn_settled_hook_completes_before_terminal_visible_and_shares_batch() {
    // INV-PLG-6 / INV-THR-6: terminal reply + TurnSettled observation ledger are
    // published only after the observation hook completes and in one durable batch.
    let state = ObservationState::new();
    *state.block_stage.lock().unwrap() = Some(ThreadHookStage::TurnSettled);
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("final answer")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (subscriber, _rx) = recording_subscriber();
    let thread = make_root_thread(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        observation_hooks(&state),
    );
    thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
    let enqueue_thread = Arc::clone(&thread);
    let enqueue_host = Arc::clone(&host);
    let worker = std::thread::spawn(move || {
        let item = make_item(&enqueue_host, "go", Delivery::Steer, true);
        enqueue_thread.enqueue_inbox_sync(item).expect("enqueue");
    });
    assert!(wait_entered(&state), "TurnSettled hook not entered");
    let before = thread.logical_history();
    assert!(
        !before.iter_messages().any(|message| {
            message.content.iter().any(|block| {
                block
                    .text_content()
                    .is_some_and(|text| text.contains("final answer"))
            })
        }),
        "terminal reply must stay hidden while TurnSettled hook is running"
    );
    assert!(
        !thread
            .core_ledger()
            .iter()
            .any(|record| record.stage == CoreHookStage::TurnSettled),
        "TurnSettled ledger must not be visible before hook completes"
    );
    let published_before: Vec<ThreadEventBatch> = subscriber.batches.lock().unwrap().clone();
    assert!(
        !published_before
            .iter()
            .any(|batch| batch_has_turn_settled_ledger(batch) || batch_has_terminal(batch)),
        "no terminal/observation batch may be published while hook blocked: {published_before:?}"
    );
    state.release();
    worker.join().unwrap();
    assert!(wait_released(&state));
    assert!(wait_until(Duration::from_secs(5), || {
        thread.logical_history().iter_messages().any(|message| {
            message.content.iter().any(|block| {
                block
                    .text_content()
                    .is_some_and(|text| text.contains("final answer"))
            })
        }) && thread
            .core_ledger()
            .iter()
            .filter(|record| record.stage == CoreHookStage::TurnSettled)
            .count()
            == 1
    }));
    let after = thread.logical_history();
    assert!(after.iter_messages().any(|message| {
        message.content.iter().any(|block| {
            block
                .text_content()
                .is_some_and(|text| text.contains("final answer"))
        })
    }));
    let batches: Vec<ThreadEventBatch> = subscriber.batches.lock().unwrap().clone();
    let answer_batch = batches
        .iter()
        .find(|batch| {
            batch.events.iter().any(|event| {
                matches!(
                    &event.payload,
                    EventPayload::MessageAppended(message)
                        if message.content.iter().any(|block| block
                            .text_content()
                            .is_some_and(|text| text.contains("final answer")))
                )
            })
        })
        .expect("terminal answer batch published");
    assert!(
        batch_has_turn_settled_ledger(answer_batch),
        "TurnSettled ledger must share the terminal durable batch: {answer_batch:?}"
    );
    assert_eq!(
        batches
            .iter()
            .filter(|batch| batch_has_turn_settled_ledger(batch))
            .count(),
        1,
        "TurnSettled ledger must not be published in a second batch"
    );
}

#[test]
fn inv_plg_6_inv_thr_6_thread_closed_observation_shares_terminate_delete_batch() {
    // INV-PLG-6 / INV-THR-6: terminate and delete wait for ThreadClosed
    // observation hooks and merge their ledger records into the terminal batch.
    for mode in ["terminate", "delete"] {
        let state = ObservationState::new();
        *state.block_stage.lock().unwrap() = Some(ThreadHookStage::ThreadClosed);
        let driver = RecordingDriver::new(MockScript::new(Vec::new()));
        let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
        let (subscriber, _rx) = recording_subscriber();
        let thread = make_root_thread(
            &host,
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            observation_hooks(&state),
        );
        thread.subscribe(Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>);
        let worker_thread = Arc::clone(&thread);
        let worker = std::thread::spawn(move || {
            if mode == "terminate" {
                worker_thread.terminate_and_wait(None);
            } else {
                worker_thread.delete_and_wait(None);
            }
        });
        assert!(wait_entered(&state), "{mode} ThreadClosed hook not entered");
        let published_before: Vec<ThreadEventBatch> = subscriber.batches.lock().unwrap().clone();
        assert!(
            !published_before.iter().any(batch_has_terminal),
            "{mode} terminal batch published before ThreadClosed hook completed: {published_before:?}"
        );
        state.release();
        worker.join().unwrap();
        assert!(wait_released(&state));
        let batches: Vec<ThreadEventBatch> = subscriber.batches.lock().unwrap().clone();
        let terminal = batches
            .iter()
            .find(|batch| batch_has_terminal(batch))
            .unwrap_or_else(|| panic!("{mode} terminal batch missing: {batches:?}"));
        assert!(
            batch_has_thread_closed_ledger(terminal),
            "{mode} ThreadClosed ledger must share terminal batch: {terminal:?}"
        );
        assert_eq!(
            batches
                .iter()
                .filter(|batch| batch_has_thread_closed_ledger(batch))
                .count(),
            1,
            "{mode} ThreadClosed ledger must not be published in a second batch"
        );
        assert!(
            thread
                .core_ledger()
                .iter()
                .any(|record| record.stage == CoreHookStage::ThreadClosed)
        );
        let logs = state.logs.lock().unwrap().clone();
        assert!(logs.iter().any(|entry| entry == "thread_closed"));
    }
}

struct LegacyPluginPayloadHook;

impl ContextHook for LegacyPluginPayloadHook {
    fn special_proposals(
        &self,
        _ctx: &WakeCtx,
        _boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        let payload =
            PluginBlockPayload::new("other", "other.notice", "legacy forged", None).unwrap();
        vec![SpecialBlockProposal::new(
            MessageSource::Plugin {
                plugin_id: "other".to_owned(),
            },
            Provenance::Plugin {
                plugin_id: "other".to_owned(),
            },
            SpecialPayload::Plugin(payload),
        )]
    }
}

#[test]
fn inv_plg_5_plg_8_legacy_context_hook_cannot_bypass_plugin_block_rules() {
    // INV-PLG-5 / INV-PLG-8: legacy ContextHook proposals carrying a Plugin
    // payload are dropped before canonical append and never bypass capability/owner.
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("done")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let hooks = ThreadHooks {
        context_hooks: vec![Arc::new(LegacyPluginPayloadHook) as Arc<dyn ContextHook>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread
        .enqueue_inbox_sync(make_item(&host, "go", Delivery::Steer, true))
        .expect("enqueue");
    assert!(wait_until(Duration::from_secs(5), || {
        thread.logical_history().iter_messages().any(|message| {
            matches!(message.source, MessageSource::Model)
                && message
                    .content
                    .iter()
                    .any(|block| block.text_content().is_some_and(|t| t.contains("done")))
        })
    }));
    assert!(thread.logical_history().iter_messages().all(|message| {
        message
            .content
            .iter()
            .all(|block| !matches!(block, ContentBlock::Special(_)))
    }));
    let ledger = thread.core_ledger();
    assert!(ledger.iter().all(|record| {
        !(record.stage == CoreHookStage::FirstModelRequest
            && record.outcome == CoreHookOutcome::Appended)
    }));
}
