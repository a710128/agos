//! Thread lane tests for Plugin block proposals and fail-before-model handling.

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use support::*;

struct BadLedgerRuntime;

impl ThreadPluginRuntime for BadLedgerRuntime {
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
    fn invoke_hook(
        &self,
        stage: ThreadHookStage,
        _call: &ThreadHookCall<'_>,
    ) -> Vec<PluginHookResult> {
        if stage == ThreadHookStage::FirstModelRequest {
            vec![PluginHookResult {
                plugin_id: "bad id".to_owned(),
                outcome: HookOutcome::Empty,
                allowed_core_blocks: BTreeSet::new(),
                failed: false,
                diagnostic: None,
            }]
        } else {
            Vec::new()
        }
    }
}

#[test]
fn inv_plg_6_fail_before_model_records_core_ledger_invalid_and_zero_driver_requests() {
    // INV-PLG-6 / INV-THR-5: invalid generated core ledger owner fails closed
    // before any model request; terminal error is core_ledger_invalid, turn
    // settles Failed, and no driver request is issued.
    let driver = RecordingDriver::new(MockScript::new(vec![MockStep::new(MockOutcome::response(
        vec!["never".to_owned()],
        FinishReason::Stop,
    ))]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        plugin_runtime: Some(Arc::new(BadLedgerRuntime)),
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let item = make_item(&host, "go", Delivery::Steer, true);
    let trigger_message_id = item.id.clone();
    thread.enqueue_inbox_sync(item).expect("enqueue");

    let settled = recv_timeout(&settled_rx, 5000).expect("turn settled failed");
    assert_eq!(settled.outcome, TurnOutcome::Failed);
    assert_eq!(settled.root.trigger_message_id, trigger_message_id);
    assert!(driver.inputs().is_empty(), "driver must not be called");
    let terminal = thread.terminal_error().expect("terminal error");
    assert_eq!(terminal.agos_code.as_deref(), Some("core_ledger_invalid"));
    assert!(!terminal.retryable);
    assert!(all_events(&thread).iter().any(|event| matches!(
        &event.payload,
        EventPayload::ExecutionInterrupted(payload)
            if payload.reason == "core_ledger_invalid"
    )));
    assert_eq!(observer.settled.lock().unwrap().len(), 1);
    assert!(settled_rx.recv_timeout(Duration::from_millis(50)).is_err());
}
