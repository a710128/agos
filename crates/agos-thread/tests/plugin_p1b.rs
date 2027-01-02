//! Thread lane tests for Plugin block proposals and fail-before-model handling.

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use support::*;

fn response_step(text: &str) -> MockStep {
    MockStep::new(MockOutcome::response(
        vec![text.to_owned()],
        FinishReason::Stop,
    ))
}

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
    fn has_registered_hook(
        &self,
        _bot_id: &BotId,
        _thread_id: &ThreadId,
        stage: ThreadHookStage,
    ) -> bool {
        stage == ThreadHookStage::FirstModelRequest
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
                special_blocks: true,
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

struct DraftRuntime;

impl ThreadPluginRuntime for DraftRuntime {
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
        stage == ThreadHookStage::FirstModelRequest
    }
    fn invoke_hook(
        &self,
        stage: ThreadHookStage,
        call: &ThreadHookCall<'_>,
    ) -> Vec<PluginHookResult> {
        if stage == ThreadHookStage::FirstModelRequest && !call.executed_plugins.contains("probe") {
            vec![PluginHookResult {
                plugin_id: "probe".to_owned(),
                outcome: HookOutcome::Propose(ProposalSet {
                    blocks: vec![PluginBlockDraft::new("probe.first", "first body")],
                    core_blocks: Vec::new(),
                }),
                allowed_core_blocks: BTreeSet::new(),
                special_blocks: true,
                failed: false,
                diagnostic: None,
            }]
        } else {
            Vec::new()
        }
    }
}

fn plugin_first_block_count(thread: &Thread) -> usize {
    thread
        .logical_history()
        .iter_messages()
        .filter(|message| {
            message.content.iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::Plugin
                            && matches!(
                                &special.payload,
                                SpecialPayload::Plugin(payload)
                                    if payload.plugin_kind == "probe.first"
                            )
                )
            })
        })
        .count()
}

fn plugin_first_ledger_count(thread: &Thread) -> usize {
    thread
        .core_ledger()
        .iter()
        .filter(|record| {
            record.stage == CoreHookStage::FirstModelRequest
                && record.owner
                    == CoreHookOwner::Plugin {
                        plugin_id: "probe".to_owned(),
                    }
        })
        .count()
}

#[test]
fn inv_plg_6_inv_thr_10_plugin_block_not_duplicated_on_tool_continuation() {
    // INV-PLG-6 / INV-THR-10: FirstModelRequest Plugin block is appended once
    // and tool continuation within the same root does not append it again.
    let driver = RecordingDriver::new(MockScript::new(vec![
        script_tool_calls(vec![tool_delta(0, "echo", "x")]),
        response_step("after-tool"),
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
        plugin_runtime: Some(Arc::new(DraftRuntime)),
        tool_sources: vec![tool as Arc<dyn ToolSource>],
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    thread
        .enqueue_inbox_sync(make_item(&host, "go", Delivery::Steer, true))
        .expect("enqueue");
    let settled = recv_timeout(&settled_rx, 5000).expect("settled");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(driver.inputs().len(), 2);
    assert_eq!(plugin_first_block_count(&thread), 1);
    assert_eq!(plugin_first_ledger_count(&thread), 1);
}

#[test]
fn inv_plg_6_inv_thr_10_plugin_block_not_duplicated_on_model_retry() {
    // INV-PLG-6 / INV-THR-10: retryable model failure retries the same root
    // without re-invoking or duplicating the FirstModelRequest Plugin block.
    let driver = RecordingDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::error("rate_limited", "later", true)),
        response_step("retried"),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        plugin_runtime: Some(Arc::new(DraftRuntime)),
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
    assert_eq!(driver.inputs().len(), 2);
    assert_eq!(plugin_first_block_count(&thread), 1);
    assert_eq!(plugin_first_ledger_count(&thread), 1);
}

#[test]
fn inv_plg_6_inv_thr_10_restart_recovery_does_not_duplicate_plugin_block_same_root() {
    // INV-PLG-6 / INV-THR-10 / INV-PERS-8: a restored root whose persisted core
    // ledger already recorded FirstModelRequest for the plugin skips the hook
    // and does not append a duplicate Plugin block.
    let driver = RecordingDriver::new(MockScript::new(vec![response_step("resumed")]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let bot_id = ids.next_bot_id();
    let original_trigger = ids.next_message_id();
    let plugin_message_id = ids.next_message_id();
    let restart_notice_id = host.ids().next_message_id();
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
    let plugin_payload =
        PluginBlockPayload::new("probe", "probe.first", "first body", None).unwrap();
    let plugin_block = SpecialBlock::new(
        SpecialPayload::Plugin(plugin_payload.clone()),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .unwrap();
    let plugin_message = Message::from_parts(
        plugin_message_id.clone(),
        thread_id.clone(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(plugin_block)],
        false,
        "plugin-first",
        None,
        Timestamp::from_unix_millis(1_700_000_000_001),
    );
    let ledger_record = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: original_trigger.clone(),
        },
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::FirstModelRequest,
        0,
        CoreHookOutcome::Appended,
        vec![plugin_message_id.clone()],
    )
    .unwrap();
    let events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(1_700_000_000_002),
            EventPayload::TurnResumed(TurnResumedPayload {
                trigger_message_id: original_trigger.clone(),
                attempt: 1,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(1_700_000_000_003),
            EventPayload::ThreadHookExecuted(ledger_record.clone()),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(1_700_000_000_004),
            EventPayload::MessageAppended(plugin_message.clone()),
        ),
    ];
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        events,
        vec![original_message, plugin_message],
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
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        plugin_runtime: Some(Arc::new(DraftRuntime)),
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
        auto_resume: false,
        core_state: CoreThreadState::new(),
        core_ledger: vec![ledger_record],
    };
    let thread = Thread::restore(config, data).expect("restore");
    host.register(thread.clone());
    thread.resume_recovered_work();
    let settled = recv_timeout(&settled_rx, 5000).expect("settled resumed root");
    assert_eq!(settled.outcome, TurnOutcome::Completed);
    assert_eq!(settled.root.trigger_message_id, original_trigger);
    assert_eq!(plugin_first_block_count(&thread), 1);
    assert_eq!(plugin_first_ledger_count(&thread), 1);
}
