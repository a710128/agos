#![allow(missing_docs)]

use agos_domain::{
    BotId, ContentBlock, EventEnvelope, EventPayload, HistorySegment, ItemType, JobStartedPayload,
    JobType, JsonValue, LogicalHistory, Message, MessageId, MessageSource, Provenance, SegmentId,
    SpecialBlock, SpecialKind, SpecialPayload, TaskTag, ThreadId, Timestamp, ToolCallId,
    ToolCallStartedPayload, ToolUnavailableStatus, TurnId,
};
use agos_thread::{
    ContextHook, Durability, Ownership, SpecialBoundary, TaskBudgets, TaskContext, ToolError,
    ToolExecution, ToolName, ToolPolicy, ToolSpec, WakeCtx,
};
use agos_tools::{
    ToolCallContext, ToolInvoker, ToolReference, ToolRuntime, collect_tool_references,
    missing_tool_names, tool_unavailable_payload_for_history,
};
use std::sync::Arc;

struct SimpleInvoker;

impl ToolInvoker for SimpleInvoker {
    fn job_type(&self) -> Option<JobType> {
        Some(JobType::Shell)
    }

    fn invoke(&self, _ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        Ok(ToolExecution::ok("x"))
    }
}

fn bot() -> BotId {
    BotId::parse("bot_018f0000-0000-7000-8000-000000000020").unwrap()
}

fn thread() -> ThreadId {
    ThreadId::parse("thr_018f0000-0000-7000-8000-000000000020").unwrap()
}

fn message_id(n: u128) -> MessageId {
    MessageId::parse(format!("msg_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn call_id(n: u128) -> ToolCallId {
    ToolCallId::parse(format!("call_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn segment_id(n: u128) -> SegmentId {
    SegmentId::parse(format!("seg_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn history() -> LogicalHistory {
    let bot_id = bot();
    let thread_id = thread();
    let call_old = call_id(1);
    let call_job = call_id(2);
    let reply_id = message_id(1);
    let tool_result_id = message_id(2);
    let call_block = ContentBlock::tool_call(
        call_old.clone(),
        "old_tool",
        JsonValue::String("x".to_owned()),
        Provenance::Model {
            driver: "mock".to_owned(),
            model: "mock".to_owned(),
        },
    );
    let result_block = ContentBlock::tool_result(
        call_old.clone(),
        "done",
        false,
        Provenance::Tool {
            name: "old_tool".to_owned(),
        },
    );
    let reply = Message::new(
        reply_id.clone(),
        thread_id.clone(),
        MessageSource::Model,
        vec![call_block],
        false,
        "reply",
        Timestamp::from_unix_millis(1),
    );
    let result = Message::new(
        tool_result_id,
        thread_id.clone(),
        MessageSource::Tool {
            name: "old_tool".to_owned(),
        },
        vec![result_block],
        false,
        "result",
        Timestamp::from_unix_millis(2),
    );
    let events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(1),
            EventPayload::ToolCallStarted(ToolCallStartedPayload {
                call_id: call_old,
                turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000001").unwrap(),
                reply_message_id: reply_id.clone(),
                provider_call_id: None,
                tool_name: "old_tool".to_owned(),
                input: JsonValue::Null,
                idempotency_key: "k1".to_owned(),
                attempt: 1,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(2),
            EventPayload::JobStarted(JobStartedPayload {
                job_id: call_job.clone(),
                call_id: call_job,
                turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000001").unwrap(),
                reply_message_id: reply_id.clone(),
                tool_name: "gone_shell".to_owned(),
                job_type: JobType::Shell,
                input: JsonValue::Null,
                background: true,
                notification_id: Some(message_id(9)),
                child_thread_id: None,
            }),
        ),
    ];
    let prefix = Arc::new(HistorySegment::new(
        segment_id(1),
        thread_id.clone(),
        None,
        events,
        vec![reply, result],
    ));
    let child = HistorySegment::append_child(
        &prefix,
        segment_id(2),
        thread_id.clone(),
        vec![EventEnvelope::for_thread(
            bot_id,
            thread_id,
            Timestamp::from_unix_millis(3),
            EventPayload::ToolCallStarted(ToolCallStartedPayload {
                call_id: call_id(3),
                turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000002").unwrap(),
                reply_message_id: message_id(3),
                provider_call_id: None,
                tool_name: "old_tool".to_owned(),
                input: JsonValue::Null,
                idempotency_key: "k2".to_owned(),
                attempt: 1,
            }),
        )],
        Vec::new(),
    );
    LogicalHistory::from_segment(child)
}

fn append_tool_unavailable(
    history: &LogicalHistory,
    n: u128,
    payload: agos_domain::ToolUnavailablePayload,
) -> LogicalHistory {
    let block = SpecialBlock::new(SpecialPayload::ToolUnavailable(payload), Provenance::System)
        .expect("valid tool unavailable block");
    let message = Message::from_parts(
        message_id(n),
        thread(),
        MessageSource::System,
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(block)],
        false,
        "",
        None,
        Timestamp::from_unix_millis(10),
    );
    let head = history.segments().last().cloned().expect("head");
    let seg = HistorySegment::append_child(
        &head,
        segment_id(n),
        thread(),
        vec![Envelope_for_message(message.clone())],
        vec![message],
    );
    LogicalHistory::from_segment(seg)
}

#[allow(non_snake_case)]
fn Envelope_for_message(message: Message) -> EventEnvelope {
    EventEnvelope::for_thread(
        bot(),
        thread(),
        Timestamp::from_unix_millis(10),
        EventPayload::MessageAppended(message),
    )
}

fn append_tool_call(history: &LogicalHistory, n: u128) -> LogicalHistory {
    let call = call_id(n);
    let message = Message::new(
        message_id(n),
        thread(),
        MessageSource::Model,
        vec![ContentBlock::tool_call(
            call.clone(),
            "old_tool",
            JsonValue::Null,
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "mock".to_owned(),
            },
        )],
        false,
        "",
        Timestamp::from_unix_millis(20),
    );
    let head = history.segments().last().cloned().expect("head");
    let seg = HistorySegment::append_child(
        &head,
        segment_id(n),
        thread(),
        vec![Envelope_for_message(message.clone())],
        vec![message],
    );
    LogicalHistory::from_segment(seg)
}

#[test]
fn unavailable_payload_sorts_dedups_and_is_idempotent_until_signature_changes() {
    let history = history();
    let references = collect_tool_references(&history);
    assert!(references.iter().any(|r| r.tool_name == "old_tool"));
    assert!(references.iter().any(|r| r.tool_name == "gone_shell"));
    let available = |name: &str| name == "present_tool";
    let first = tool_unavailable_payload_for_history(&history, available).expect("payload");
    assert_eq!(first.status, ToolUnavailableStatus::Unavailable);
    assert_eq!(
        first.tools,
        vec!["gone_shell".to_owned(), "old_tool".to_owned()]
    );
    assert_eq!(
        first.message,
        agos_domain::special::TOOL_UNAVAILABLE_MESSAGE
    );

    // Persisting the block makes the same signature a no-op.
    let with_block = append_tool_unavailable(&history, 100, first.clone());
    assert!(tool_unavailable_payload_for_history(&with_block, available).is_none());

    // A new reference to a missing tool after the block changes the signature.
    let with_new_ref = append_tool_call(&with_block, 101);
    let repeated = tool_unavailable_payload_for_history(&with_new_ref, available).unwrap();
    assert_eq!(repeated, first);

    // When all previously unavailable tools recover, one available block is emitted.
    let recovered = tool_unavailable_payload_for_history(&with_block, |_| true)
        .expect("recovery available payload");
    assert_eq!(recovered.status, ToolUnavailableStatus::Available);
    assert_eq!(recovered.tools, first.tools);
    assert_eq!(
        recovered.message,
        agos_domain::special::TOOL_AVAILABLE_MESSAGE
    );
}

#[test]
fn unavailable_notice_is_absent_when_nothing_missing() {
    let history = history();
    assert!(tool_unavailable_payload_for_history(&history, |_| true).is_none());
    let references = collect_tool_references(&history);
    assert!(
        !missing_tool_names(&references, |name| name == "old_tool"
            || name == "gone_shell")
        .iter()
        .any(|name| name == "old_tool" || name == "gone_shell")
    );
    let empty = LogicalHistory::default();
    assert!(tool_unavailable_payload_for_history(&empty, |_| false).is_none());
}

#[test]
fn unavailable_missing_names_include_explicit_snapshot_and_fork_references() {
    let history = history();
    let extra = vec![
        ToolReference::snapshot("snapshot_tool", "restore-snapshot"),
        ToolReference::fork_prefix("fork_tool", "seg_018f0000-0000-7000-8000-000000000001"),
        ToolReference::snapshot("snapshot_tool", "restore-snapshot"),
    ];
    let mut refs = collect_tool_references(&history);
    refs.extend(extra);
    let missing = missing_tool_names(&refs, |name| name == "old_tool" || name == "gone_shell");
    assert_eq!(
        missing,
        vec!["fork_tool".to_owned(), "snapshot_tool".to_owned()]
    );
}

#[test]
fn inv_dom_4_context_hook_proposes_special_block_from_current_registry_only() {
    // INV-DOM-4 / INV-KER-4: detection scan uses current registry membership;
    // changing waitability of a registered tool does not produce a proposal.
    let history = history();
    let mut runtime = ToolRuntime::new();
    let mut spec = ToolSpec::new("old_tool", JsonValue::Null);
    spec.waitability = agos_thread::Waitability::Waitable;
    assert!(runtime.register_waitable(spec, Arc::new(SimpleInvoker), JobType::Shell));
    assert!(runtime.register(
        ToolSpec::new("gone_shell", JsonValue::Null),
        Arc::new(|_, _| Ok(agos_thread::ToolExecution::ok("y")))
    ));
    let ctx = WakeCtx {
        bot_id: bot(),
        thread_id: thread(),
        root: agos_domain::RootTurnKey {
            thread_id: thread(),
            trigger_message_id: message_id(1),
        },
        trigger_message_id: message_id(1),
        task_tag: Some(TaskTag::new("tag")),
        task_context: TaskContext {
            bot_id: bot(),
            thread_id: thread(),
            base_priority: 128,
            durability: Durability::Durable,
            ownership: Ownership::BotRootDetached,
            tool_policy: ToolPolicy::All,
            task_tag: None,
            budgets: TaskBudgets::default(),
            origin: agos_domain::ThreadOrigin::User,
        },
        history: history.clone(),
        delivered_message_ids: Vec::new(),
        cursors: std::collections::BTreeMap::new(),
    };
    assert!(
        runtime
            .special_proposals(&ctx, SpecialBoundary::FirstModelRequest)
            .is_empty()
    );

    // Change classification only: same name remains registered, no proposal.
    let name = ToolName::new("old_tool");
    assert!(runtime.update_waitability(&name, agos_thread::Waitability::NonWaitable));
    assert!(
        runtime
            .special_proposals(&ctx, SpecialBoundary::FirstModelRequest)
            .is_empty()
    );

    // A different registry missing names produces exactly one canonical proposal.
    let empty_runtime = ToolRuntime::new();
    let proposals = empty_runtime.special_proposals(&ctx, SpecialBoundary::FirstModelRequest);
    assert_eq!(proposals.len(), 1);
    assert_eq!(proposals[0].source, MessageSource::System);
    assert_eq!(proposals[0].provenance, Provenance::System);
    assert_eq!(
        proposals[0]
            .payload
            .as_ref()
            .expect("ToolUnavailable payload")
            .kind(),
        SpecialKind::ToolUnavailable
    );
    match proposals[0]
        .payload
        .as_ref()
        .expect("ToolUnavailable payload")
    {
        SpecialPayload::ToolUnavailable(payload) => {
            assert_eq!(payload.status, ToolUnavailableStatus::Unavailable);
            assert_eq!(
                payload.tools,
                vec!["gone_shell".to_owned(), "old_tool".to_owned()]
            );
        }
        other => panic!("unexpected payload {other:?}"),
    }
}
