#![allow(missing_docs)]
mod support;

use agos_domain::{
    ContentBlock, DeterministicIdGenerator, EventEnvelope, EventPayload, HistorySegment,
    IdGenerator, ItemType, Message, MessageSource, Provenance, ThreadId, Timestamp,
};
use agos_model::ModelDriver;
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
        cursors: BTreeMap::new(),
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
        cursors: BTreeMap::new(),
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
    let _ = host.now();
}
