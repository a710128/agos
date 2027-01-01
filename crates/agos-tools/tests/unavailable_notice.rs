#![allow(missing_docs)]

use agos_domain::{
    BotId, ContentBlock, EventEnvelope, EventPayload, HistorySegment, JobStartedPayload, JobType,
    JsonValue, LogicalHistory, Message, MessageId, MessageSource, Provenance, SegmentId, TaskTag,
    ThreadId, ToolCallId, ToolCallStartedPayload, TurnId,
};
use agos_model::{TOOL_UNAVAILABLE_MARKER, TailBlockKind};
use agos_thread::{
    ContextHook, Durability, Ownership, ProjectionScope, TaskBudgets, TaskContext, ToolError,
    ToolExecution, ToolName, ToolPolicy, ToolSpec, WakeCtx,
};
use agos_tools::{
    ToolCallContext, ToolInvoker, ToolReference, ToolRuntime, collect_tool_references,
    tool_unavailable_notice_for_history, tool_unavailable_notice_with_extra,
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
        agos_domain::Timestamp::from_unix_millis(1),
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
        agos_domain::Timestamp::from_unix_millis(2),
    );
    let events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            agos_domain::Timestamp::from_unix_millis(1),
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
            agos_domain::Timestamp::from_unix_millis(2),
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
            agos_domain::Timestamp::from_unix_millis(3),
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

#[test]
fn unavailable_notice_sorts_dedups_renders_sources_and_is_idempotent() {
    let history = history();
    let references = collect_tool_references(&history);
    assert!(references.iter().any(|r| r.tool_name == "old_tool"));
    assert!(references.iter().any(|r| r.tool_name == "gone_shell"));
    let available = |name: &str| name == "present_tool";
    let first = tool_unavailable_notice_for_history(&history, available).expect("notice");
    let second = tool_unavailable_notice_for_history(&history, available).expect("idempotent");
    assert_eq!(first, second);
    assert_eq!(first.kind, TailBlockKind::Notice);
    assert_eq!(first.provenance, Provenance::System);
    assert_eq!(first.marker.as_str(), TOOL_UNAVAILABLE_MARKER);
    assert!(first.content.contains("<agos_tool_unavailable>"));
    // Missing names are sorted and listed once even though old_tool appears twice.
    let missing_line = first
        .content
        .lines()
        .find(|line| line.starts_with("Tools referenced"))
        .unwrap();
    assert!(missing_line.contains("gone_shell, old_tool"));
    assert!(first.content.contains("gone_shell"));
    assert!(first.content.contains("tool.call.started"));
    assert!(first.content.contains("job.started"));
    assert!(first.content.contains("tool_call"));
    assert!(first.content.contains("tool_result"));
    assert!(first.content.contains("message="));
    assert!(first.content.contains("call="));
    // The notice is computed without rewriting history.
    let messages_before: Vec<Message> = history.iter_messages().cloned().collect();
    let events_before: Vec<EventEnvelope> = history.iter_events().cloned().collect();
    let _ = tool_unavailable_notice_for_history(&history, available);
    assert_eq!(
        messages_before,
        history.iter_messages().cloned().collect::<Vec<_>>()
    );
    assert_eq!(
        events_before,
        history.iter_events().cloned().collect::<Vec<_>>()
    );
}

#[test]
fn unavailable_notice_is_absent_when_nothing_missing() {
    let history = history();
    assert!(tool_unavailable_notice_for_history(&history, |_| true).is_none());
    let references = collect_tool_references(&history);
    let notice = agos_tools::tool_unavailable_notice(&references, |name| {
        name == "old_tool" || name == "gone_shell"
    });
    assert!(notice.is_none());
    let empty = LogicalHistory::default();
    assert!(tool_unavailable_notice_for_history(&empty, |_| false).is_none());
}

#[test]
fn unavailable_notice_includes_extra_snapshot_and_fork_prefix_references() {
    let history = history();
    let extra = vec![
        ToolReference::snapshot("snapshot_tool", "restore-snapshot"),
        ToolReference::fork_prefix("fork_tool", "seg_018f0000-0000-7000-8000-000000000001"),
        ToolReference::snapshot("snapshot_tool", "restore-snapshot"),
    ];
    let notice = tool_unavailable_notice_with_extra(&history, &extra, |name| {
        name == "old_tool" || name == "gone_shell"
    })
    .expect("notice");
    assert!(notice.content.contains("snapshot_tool"));
    assert!(notice.content.contains("source=restore-snapshot"));
    assert!(notice.content.contains("fork_tool"));
    assert!(
        notice
            .content
            .contains("source=seg_018f0000-0000-7000-8000-000000000001")
    );
    // Deduplicated source entry: snapshot_tool appears once in source lines.
    assert_eq!(notice.content.matches("snapshot_tool (").count(), 1);
}

#[test]
fn inv_dom_4_context_hook_recomputes_notice_from_current_registry_only() {
    // INV-DOM-4 / INV-KER-4: notice scan uses the current registry membership;
    // changing waitability of a registered tool does not produce a notice.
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
            model_projection: ProjectionScope::Full,
            task_tag: None,
            budgets: TaskBudgets::default(),

            origin: agos_domain::ThreadOrigin::User,
        },
        history: history.clone(),
        delivered_message_ids: Vec::new(),
    };
    assert!(runtime.on_wake(&ctx).is_empty());

    // Change classification only: same name remains registered, no notice.
    let name = ToolName::new("old_tool");
    assert!(runtime.update_waitability(&name, agos_thread::Waitability::NonWaitable));
    assert!(runtime.on_wake(&ctx).is_empty());

    // A different registry missing names produces exactly one notice block.
    let empty_runtime = ToolRuntime::new();
    let blocks = empty_runtime.on_wake(&ctx);
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].marker.as_str(), TOOL_UNAVAILABLE_MARKER);
    assert_eq!(blocks[0].kind, TailBlockKind::Notice);
    let payload_has_marker = blocks[0].content.starts_with("<agos_tool_unavailable>");
    assert!(payload_has_marker);
}
