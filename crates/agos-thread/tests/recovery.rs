#![allow(missing_docs)]
mod support;

use agos_domain::{
    BACKGROUND_TASK_SNAPSHOT_MARKER, ContentBlock, CoreHookExecution, CoreHookOutcome,
    CoreHookOwner, CoreHookScope, CoreHookStage, CorePermissionsState, CoreThreadState, Delivery,
    DeterministicIdGenerator, ERROR_CONTEXT_MARKER, EventEnvelope, EventPayload, HistorySegment,
    IdGenerator, ItemType, JsonValue, Message, MessageId, MessageSource, Provenance,
    RESTART_NOTICE_MARKER, SpecialBlock, SpecialKind, SpecialPayload, TerminalErrorRef, ThreadId,
    Timestamp,
};
use agos_model::{MockOutcome, MockScript, MockStep, ModelDriver, RESTART_NOTICE_MESSAGE};
use agos_thread::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use support::*;

fn root_config(
    host: &Arc<TestHost>,
    driver: Arc<dyn ModelDriver>,
    thread_id: ThreadId,
) -> ThreadConfig {
    let bot_id = host.ids().next_bot_id();
    let mut config = ThreadConfig::new(bot_id, thread_id, host.clone(), driver);
    config.ownership = Ownership::BotRootDetached;
    config.durability = Durability::Durable;
    config
}

#[test]
fn inv_pers_8_inv_hist_3_restore_shares_prefix_arc_and_recover_cancels_open_tool_once() {
    let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
        vec![],
    ))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let source_id = ids.next_thread_id();
    let thread_id = ids.next_thread_id();
    let bot_id = ids.next_bot_id();
    let parent_segment = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        source_id.clone(),
        None,
        Arc::<[EventEnvelope]>::from([]),
        Arc::from([Message::from_parts(
            ids.next_message_id(),
            source_id.clone(),
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("prefix", Provenance::User)],
            true,
            "prefix",
            None,
            Timestamp::from_unix_millis(1_700_000_000_000),
        )]),
    ));
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        Some(Arc::clone(&parent_segment)),
        Arc::<[EventEnvelope]>::from([]),
        Arc::<[Message]>::from([]),
    ));
    let call_id = ids.next_tool_call_id();
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    let trigger_id = ids.next_message_id();
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Active),
        head: Some(head),
        fork: None,
        pending_inbox: vec![],
        tool_calls: vec![RestoredToolCall {
            call_id: call_id.clone(),
            turn_id: turn_id.clone(),
            reply_message_id: reply_id.clone(),
            tool_name: "slow".to_owned(),
        }],
        jobs: vec![],
        turns: vec![
            RestoredTurn {
                turn_id,
                trigger_message_id: trigger_id.clone(),
                reply_message_id: reply_id,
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
                responded: false,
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
        core_ledger: vec![],
    };
    let config = root_config(&host, Arc::clone(&driver), thread_id.clone());
    let thread = Thread::restore(config, data).expect("restore");
    assert!(Arc::ptr_eq(
        thread.chain_head().unwrap().parent.as_ref().unwrap(),
        &parent_segment
    ));
    let (subscriber, _rx) = recording_subscriber();
    thread.subscribe(subscriber);
    thread.recover().expect("recover");
    let events = all_events(&thread);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                &event.payload,
                EventPayload::ToolCallFailed(payload) if payload.call_id == call_id
            ))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.payload, EventPayload::ModelFailed(_)))
            .count(),
        1
    );
    let messages = thread.logical_messages();
    assert!(messages.iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolResult { is_error: true, .. }))
    }));
    // Idempotent second recover emits no additional terminal events.
    let before = events.len();
    thread.recover().expect("recover again");
    assert_eq!(all_events(&thread).len(), before);
    let _ = (bot_id, source_id);
}

#[test]
fn inv_pers_8_thread_recover_resume_exhausted_stops_without_restart_input() {
    let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
        vec![],
    ))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let trigger_id = ids.next_message_id();
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    let trigger_message = Message::from_parts(
        trigger_id.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("work", Provenance::User)],
        true,
        "work",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::<[EventEnvelope]>::from([]),
        Arc::from([trigger_message]),
    ));
    let mut resume_counts = BTreeMap::new();
    resume_counts.insert(trigger_id.clone(), 10);
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Active),
        head: Some(head),
        fork: None,
        pending_inbox: vec![],
        tool_calls: vec![],
        jobs: vec![],
        turns: vec![RestoredTurn {
            turn_id,
            trigger_message_id: trigger_id,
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
        auto_resume: true,
        core_state: Default::default(),
        core_ledger: vec![],
    };
    let config = root_config(&host, Arc::clone(&driver), thread_id.clone());
    let thread = Thread::restore(config, data).expect("restore");
    let (subscriber, _rx) = recording_subscriber();
    thread.subscribe(subscriber);
    thread.recover().expect("recover");
    let error = thread.terminal_error().expect("terminal error");
    assert_eq!(error.agos_code.as_deref(), Some("resume_exhausted"));
    let events = all_events(&thread);
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "resume_exhausted"
    )));
    assert!(thread.pending_inbox().is_empty());
    // INV-THR-10: exhausted resume does not enqueue a RestartNotice or fabricate
    // a background task snapshot.
    assert!(!thread.logical_messages().iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special)
                    if special.kind == SpecialKind::RestartNotice
                        || special.kind == SpecialKind::BackgroundTaskSnapshot
            )
        })
    }));
    assert!(!events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::InboxEnqueued(payload)
            if payload.item.content.iter().any(|block| matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice
            ))
    )));
    let _ = host.now();
}

#[test]
fn inv_thr_10_inv_pers_8_restored_error_context_is_not_duplicated() {
    // INV-THR-10 / INV-PERS-8: canonical ErrorContext blocks remain the single
    // durable truth across restore. A consumed terminal error (target present)
    // is never re-injected; an unconsumed terminal error is attached once to
    // the next user and not duplicated afterwards.
    for (tag, target_present) in [("consumed", true), ("pending", false)] {
        let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
            vec![
                MockStep::new(MockOutcome::response(
                    vec!["first".to_owned()],
                    agos_model::FinishReason::Stop,
                )),
                MockStep::new(MockOutcome::response(
                    vec!["second".to_owned()],
                    agos_model::FinishReason::Stop,
                )),
            ],
        ))) as Arc<dyn ModelDriver>;
        let host = TestHost::new(Arc::clone(&driver));
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let thread_id = ids.next_thread_id();
        let prior_user = Message::from_parts(
            ids.next_message_id(),
            thread_id.clone(),
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("prior", Provenance::User)],
            true,
            "prior",
            None,
            Timestamp::from_unix_millis(1_700_000_000_000),
        );
        let head = Arc::new(HistorySegment::new(
            ids.next_segment_id(),
            thread_id.clone(),
            None,
            Arc::<[EventEnvelope]>::from([]),
            Arc::from([prior_user.clone()]),
        ));
        let target = target_present.then(|| prior_user.id.clone());
        let data = ThreadRestoreData {
            status: Some(LifecycleState::Active),
            head: Some(head),
            fork: None,
            pending_inbox: vec![],
            tool_calls: vec![],
            jobs: vec![],
            turns: vec![],
            checkpoints: vec![],
            resume_counts: BTreeMap::new(),
            terminal_error: Some(TerminalErrorRef::non_retryable(
                Some("bad_model".to_owned()),
                format!("{ERROR_CONTEXT_MARKER} boom"),
            )),
            terminal_error_target: target,
            interrupted_suspended: false,
            steer_changed_inbox_ids: vec![],
            auto_resume: false,
            core_state: Default::default(),
            core_ledger: vec![],
        };
        let config = root_config(&host, Arc::clone(&driver), thread_id.clone());
        let thread = Thread::restore(config, data).expect("restore");
        host.register(Arc::clone(&thread));
        let first = make_item(&host, &format!("user-{tag}-1"), Delivery::Steer, true);
        thread
            .enqueue_inbox_sync(first.clone())
            .expect("enqueue first");
        let wait_thread = Arc::clone(&thread);
        assert!(host.wait_until(|_| {
            wait_thread
                .logical_messages()
                .iter()
                .any(|message| message.source == MessageSource::Model)
        }));
        let messages = thread.logical_messages();
        let error_count = |messages: &[Message]| {
            messages
                .iter()
                .flat_map(|message| message.content.iter())
                .filter(|block| {
                    matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext)
                })
                .count()
        };
        if target_present {
            assert_eq!(
                error_count(&messages),
                0,
                "{tag}: consumed error not re-injected"
            );
        } else {
            assert_eq!(
                error_count(&messages),
                1,
                "{tag}: pending error attached once"
            );
            let error_block = messages
                .iter()
                .flat_map(|message| message.content.iter())
                .find_map(|block| match block {
                    ContentBlock::Special(special) if special.kind == SpecialKind::ErrorContext => {
                        Some(special)
                    }
                    _ => None,
                })
                .expect("error context");
            let SpecialPayload::ErrorContext(payload) = &error_block.payload else {
                panic!("expected ErrorContext");
            };
            assert!(!payload.message.contains(ERROR_CONTEXT_MARKER));
            assert!(payload.message.contains("&lt;agos_error_context&gt;"));
            let rendered = agos_model::render_special(error_block).expect("render");
            assert_eq!(rendered.matches(ERROR_CONTEXT_MARKER).count(), 1);
        }
        let second = make_item(&host, &format!("user-{tag}-2"), Delivery::Steer, true);
        thread.enqueue_inbox_sync(second).expect("enqueue second");
        let wait_thread = Arc::clone(&thread);
        assert!(host.wait_until(|_| {
            wait_thread
                .logical_messages()
                .iter()
                .filter(|message| message.source == MessageSource::Model)
                .count()
                >= 2
        }));
        let expected = if target_present { 0 } else { 1 };
        assert_eq!(
            error_count(&thread.logical_messages()),
            expected,
            "{tag}: no duplicate ErrorContext block on later user"
        );
    }
}

#[test]
fn inv_thr_10_restart_notice_single_fixed_block_at_limit_without_snapshot() {
    // INV-THR-10 / INV-PERS-8: restart auto-resume enqueues exactly one
    // wake=true synthetic RestartNotice with fixed text at the attempt limit
    // (10), no extra BackgroundTaskSnapshot, and re-recover/resume is idempotent.
    let driver = RecordingDriver::new(MockScript::new(vec![MockStep::new(MockOutcome::response(
        vec!["continued".to_owned()],
        agos_model::FinishReason::Stop,
    ))]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let trigger_id = ids.next_message_id();
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    let trigger_message = Message::from_parts(
        trigger_id.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("work", Provenance::User)],
        true,
        "work",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::<[EventEnvelope]>::from([]),
        Arc::from([trigger_message]),
    ));
    let mut resume_counts = BTreeMap::new();
    resume_counts.insert(trigger_id.clone(), 9);
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Active),
        head: Some(head),
        fork: None,
        pending_inbox: vec![],
        tool_calls: vec![],
        jobs: vec![],
        turns: vec![RestoredTurn {
            turn_id,
            trigger_message_id: trigger_id.clone(),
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
        auto_resume: true,
        core_state: Default::default(),
        core_ledger: vec![],
    };
    let config = root_config(
        &host,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        thread_id.clone(),
    );
    let thread = Thread::restore(config, data).expect("restore");
    host.register(Arc::clone(&thread));
    thread.recover().expect("recover");
    let pending = thread.pending_inbox();
    assert_eq!(pending.len(), 1, "exactly one RestartNotice item");
    let item = &pending[0];
    assert_eq!(item.item_type, ItemType::Synthetic);
    assert!(item.wake);
    let [ContentBlock::Special(special)] = item.content.as_slice() else {
        panic!("RestartNotice must be single-block");
    };
    assert_eq!(special.kind, SpecialKind::RestartNotice);
    let SpecialPayload::RestartNotice(payload) = &special.payload else {
        panic!("expected RestartNotice");
    };
    assert_eq!(payload.attempt, 10);
    assert_eq!(payload.message, RESTART_NOTICE_MESSAGE);
    let rendered = agos_model::render_special(special).expect("render restart");
    assert_eq!(rendered.matches(RESTART_NOTICE_MARKER).count(), 1);
    assert_eq!(
        item.metadata.as_ref().and_then(|metadata| match metadata {
            JsonValue::Object(map) => map.get("notice"),
            _ => None,
        }),
        Some(&JsonValue::String("restart".to_owned()))
    );
    assert!(!thread.logical_messages().iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special)
                    if special.kind == SpecialKind::BackgroundTaskSnapshot
            )
        })
    }));

    // Second recover is idempotent: no duplicate RestartNotice.
    let events_before = all_events(&thread).len();
    thread.recover().expect("recover again");
    assert_eq!(all_events(&thread).len(), events_before);
    assert_eq!(thread.pending_inbox().len(), 1);

    // Resuming delivers the RestartNotice once and does not duplicate it.
    thread.resume_recovered_work();
    let wait_thread = Arc::clone(&thread);
    assert!(host.wait_until(|_| {
        wait_thread
            .logical_messages()
            .iter()
            .any(|message| message.source == MessageSource::Model)
    }));
    let messages = thread.logical_messages();
    let restart_blocks: Vec<_> = messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(restart_blocks.len(), 1);
    assert_eq!(
        restart_blocks[0].payload,
        SpecialPayload::RestartNotice(payload.clone())
    );
    assert!(!messages.iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special)
                    if special.kind == SpecialKind::BackgroundTaskSnapshot
            )
        })
    }));
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 1);
    let input_restart_count = inputs[0]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter(|block| {
            matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice)
        })
        .count();
    assert_eq!(input_restart_count, 1);
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.item_type == Some(ItemType::Synthetic))
            .count(),
        1,
        "only the RestartNotice synthetic message was added"
    );
    assert!(!format!("{:?}", thread.logical_messages()).contains(BACKGROUND_TASK_SNAPSHOT_MARKER));
}

#[test]
fn inv_thr_10_inv_pers_12_restore_rejects_core_ledger_target_outside_history() {
    // INV-THR-10 / INV-PERS-12: Thread::restore validates core ledger and core
    // state targets against restored logical history (including placeholders).
    let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
        vec![],
    ))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let message_id = ids.next_message_id();
    let message = Message::from_parts(
        message_id.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("history", Provenance::User)],
        true,
        "history",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::<[EventEnvelope]>::from([]),
        Arc::from([message]),
    ));
    let make_data =
        |core_ledger: Vec<CoreHookExecution>, core_state: CoreThreadState| -> ThreadRestoreData {
            ThreadRestoreData {
                status: Some(LifecycleState::Active),
                head: Some(Arc::clone(&head)),
                fork: None,
                pending_inbox: vec![],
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
                core_state,
                core_ledger,
            }
        };
    let config = || root_config(&host, Arc::clone(&driver), thread_id.clone());

    let valid_ledger = vec![
        CoreHookExecution::new(
            CoreHookScope::Thread,
            CoreHookOwner::Plugin {
                plugin_id: "probe".to_owned(),
            },
            CoreHookStage::ThreadInit,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .unwrap(),
        CoreHookExecution::new(
            CoreHookScope::RootTurn {
                trigger_message_id: message_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "probe".to_owned(),
            },
            CoreHookStage::FirstModelRequest,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .unwrap(),
        CoreHookExecution::new(
            CoreHookScope::Message {
                message_id: message_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "probe".to_owned(),
            },
            CoreHookStage::InboxDelivered,
            0,
            CoreHookOutcome::Observed,
            vec![],
        )
        .unwrap(),
    ];
    let valid_state = CoreThreadState {
        permissions: Some(CorePermissionsState {
            allowed: vec!["read".to_owned()],
            forbidden: vec![],
            applied: true,
        }),
        ..CoreThreadState::default()
    };
    Thread::restore(config(), make_data(valid_ledger, valid_state))
        .expect("restore with real history targets");

    let missing = MessageId::parse("msg_018f0000-0000-7000-8000-0000000000fc").unwrap();
    let placeholder = MessageId::parse("msg_01800000-0000-7000-8000-000000000000").unwrap();
    for target in [&missing, &placeholder] {
        let invalid_ledger = vec![
            CoreHookExecution::new(
                CoreHookScope::RootTurn {
                    trigger_message_id: target.clone(),
                },
                CoreHookOwner::Plugin {
                    plugin_id: "probe".to_owned(),
                },
                CoreHookStage::FirstModelRequest,
                0,
                CoreHookOutcome::Empty,
                vec![],
            )
            .unwrap(),
        ];
        let error = Thread::restore(
            config(),
            make_data(invalid_ledger, CoreThreadState::default()),
        )
        .err()
        .expect("ledger target outside logical history must be rejected");
        assert!(
            error.message().contains("not in thread logical history"),
            "unexpected error: {error}"
        );
        let invalid_message_ledger = vec![
            CoreHookExecution::new(
                CoreHookScope::Message {
                    message_id: target.clone(),
                },
                CoreHookOwner::Plugin {
                    plugin_id: "probe".to_owned(),
                },
                CoreHookStage::InboxDelivered,
                0,
                CoreHookOutcome::Observed,
                vec![],
            )
            .unwrap(),
        ];
        let error = Thread::restore(
            config(),
            make_data(invalid_message_ledger, CoreThreadState::default()),
        )
        .err()
        .expect("message ledger target outside logical history must be rejected");
        assert!(
            error.message().contains("not in thread logical history"),
            "unexpected error: {error}"
        );
    }
    let error = Thread::restore(
        config(),
        make_data(
            vec![],
            CoreThreadState {
                error_context_attached: BTreeMap::from([(missing.clone(), message_id.clone())]),
                ..CoreThreadState::default()
            },
        ),
    )
    .err()
    .expect("core state target outside logical history must be rejected");
    assert!(
        error.message().contains("not in thread logical history"),
        "unexpected error: {error}"
    );
}

#[test]
fn inv_thr_10_root_turn_scope_restart_uses_effective_original_trigger() {
    // INV-THR-10 / INV-PERS-12: restored core ledger/core state retain RootTurn
    // scope keyed by the original trigger on a RestartNotice history.
    let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
        vec![],
    ))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let orig = ids.next_message_id();
    let restart = ids.next_message_id();
    let orig_msg = Message::from_parts(
        orig.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("original", Provenance::User)],
        true,
        "orig",
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let restart_block = SpecialBlock::new(
        SpecialPayload::RestartNotice(agos_domain::RestartNoticePayload {
            attempt: 1,
            message: RESTART_NOTICE_MESSAGE.to_owned(),
        }),
        Provenance::System,
    )
    .unwrap();
    let restart_msg = Message::from_parts(
        restart.clone(),
        thread_id.clone(),
        MessageSource::System,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(restart_block)],
        true,
        "restart",
        None,
        Timestamp::from_unix_millis(1_700_000_000_001),
    );
    let head = Arc::new(HistorySegment::new(
        ids.next_segment_id(),
        thread_id.clone(),
        None,
        Arc::<[EventEnvelope]>::from([]),
        Arc::from([orig_msg, restart_msg]),
    ));
    let ledger = vec![
        CoreHookExecution::new(
            CoreHookScope::RootTurn {
                trigger_message_id: orig.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "probe".to_owned(),
            },
            CoreHookStage::FirstModelRequest,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .unwrap(),
    ];
    let state = CoreThreadState {
        restart_recovery: BTreeMap::from([(orig.clone(), 1)]),
        ..CoreThreadState::default()
    };
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Active),
        head: Some(head),
        fork: None,
        pending_inbox: vec![],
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
        core_state: state,
        core_ledger: ledger.clone(),
    };
    let config = root_config(&host, Arc::clone(&driver), thread_id.clone());
    let thread = Thread::restore(config, data).expect("restore original-trigger state");
    assert_eq!(thread.core_ledger(), ledger);
    assert_eq!(thread.core_state().restart_recovery.get(&orig), Some(&1));
    assert!(!thread.core_ledger().iter().any(|record| record.scope
        == CoreHookScope::RootTurn {
            trigger_message_id: restart.clone(),
        }));
}

#[test]
fn inv_plg_6_restore_rejects_duplicate_core_ledger_once_key() {
    // INV-PLG-6 / INV-PERS-12: restore fails closed on duplicate once keys.
    use agos_thread::{Thread, ThreadRestoreData};
    let driver = Arc::new(agos_model::MockDriver::new(agos_model::MockScript::new(
        vec![],
    ))) as Arc<dyn ModelDriver>;
    let host = TestHost::new(Arc::clone(&driver));
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = ids.next_thread_id();
    let record = CoreHookExecution::new(
        CoreHookScope::Thread,
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::ThreadInit,
        0,
        CoreHookOutcome::Empty,
        vec![],
    )
    .unwrap();
    let data = ThreadRestoreData {
        status: Some(LifecycleState::Terminated),
        head: None,
        fork: None,
        pending_inbox: vec![],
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
        core_ledger: vec![record.clone(), record],
    };
    let config = root_config(&host, Arc::clone(&driver), thread_id);
    let error = Thread::restore(config, data)
        .err()
        .expect("duplicate once rejected");
    assert!(
        error
            .to_string()
            .contains("duplicate restored core ledger once key")
    );
}
