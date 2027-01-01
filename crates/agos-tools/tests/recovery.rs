#![allow(missing_docs)]

use agos_domain::{BotId, JobStatus, JobType, MessageId, ThreadId, ToolCallId, TurnId};
use agos_thread::{RestoredJob, RestoredToolCall};
use agos_tools::{ToolEngine, plan_tool_recovery};

fn call_id(n: u128) -> ToolCallId {
    ToolCallId::parse(format!("call_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn message_id(n: u128) -> MessageId {
    MessageId::parse(format!("msg_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn turn_id() -> TurnId {
    TurnId::parse("turn_018f0000-0000-7000-8000-000000000001").unwrap()
}

fn job(n: u128, status: JobStatus, background: bool, active_notification: bool) -> RestoredJob {
    RestoredJob {
        job_id: call_id(n),
        call_id: call_id(n),
        turn_id: turn_id(),
        reply_message_id: message_id(n),
        tool_name: "fake_shell".to_owned(),
        job_type: JobType::Shell,
        status,
        background,
        notification_id: (background && active_notification).then(|| message_id(100 + n)),
        notification_active: active_notification,
        output: None,
        child_thread_id: None,
    }
}

fn open_tool(n: u128, name: &str) -> RestoredToolCall {
    RestoredToolCall {
        call_id: call_id(n),
        turn_id: turn_id(),
        reply_message_id: message_id(n),
        tool_name: name.to_owned(),
    }
}

#[test]
fn inv_pers_8_recovery_plan_cancels_unfinished_and_reuses_terminal_at_most_once() {
    // INV-PERS-8: unfinished tools/jobs cancel once, terminal jobs are reused
    // without duplicate events, and background cancel notifications do not wake.
    let tools = vec![
        open_tool(1, "slow"),
        open_tool(1, "slow"),
        open_tool(2, "other"),
    ];
    let jobs = vec![
        job(10, JobStatus::Running, true, true),
        job(11, JobStatus::Running, false, false),
        job(12, JobStatus::Completed, true, true),
        job(13, JobStatus::Error, false, false),
        job(14, JobStatus::Cancelled, true, false),
    ];
    let plan = plan_tool_recovery(&tools, &jobs);
    assert_eq!(
        plan.cancelled_tools,
        vec![call_id(1), call_id(2), call_id(10), call_id(11)]
    );
    assert_eq!(plan.cancelled_jobs, vec![call_id(10), call_id(11)]);
    assert_eq!(
        plan.reused_terminal_jobs,
        vec![call_id(12), call_id(13), call_id(14)]
    );
    assert_eq!(plan.notifications.len(), 1);
    assert_eq!(plan.notifications[0].notification_id, message_id(110));
    assert!(!plan.notifications[0].wake);
    let again = plan_tool_recovery(&tools, &jobs);
    assert_eq!(plan, again);
}

#[test]
fn inv_pers_8_engine_recovery_imports_cancelled_and_terminal_facts_without_rerun() {
    // INV-PERS-8: applying restored facts is idempotent and silent (Thread
    // recovery owns persisted job.completed/notification events), imported
    // running Jobs become cancelled, and terminal Jobs are reused as-is.
    let bot = BotId::parse("bot_018f0000-0000-7000-8000-000000000030").unwrap();
    let thread = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000030").unwrap();
    let engine = ToolEngine::new();
    let jobs = vec![
        job(20, JobStatus::Running, true, true),
        job(21, JobStatus::Completed, true, true),
        job(22, JobStatus::Error, false, false),
    ];
    let open = vec![open_tool(23, "slow")];
    let first = engine.apply_recovery(&bot, &thread, &jobs, &open);
    assert_eq!(first.cancelled_jobs, vec![call_id(20)]);
    assert_eq!(first.cancelled_tools, vec![call_id(20), call_id(23)]);
    assert_eq!(first.reused_terminal_jobs, vec![call_id(21), call_id(22)]);
    assert_eq!(first.notifications.len(), 1);
    assert!(!first.notifications[0].wake);
    assert_eq!(first.notifications[0].thread_id.as_ref(), Some(&thread));
    assert!(engine.take_emissions().is_empty());
    let imported_running = engine.job(&call_id(20)).unwrap();
    assert_eq!(imported_running.status, JobStatus::Cancelled);
    assert_eq!(
        imported_running
            .error
            .as_ref()
            .and_then(|e| e.agos_code.as_deref()),
        Some("cancelled")
    );
    assert_eq!(
        engine.job(&call_id(21)).unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(engine.job(&call_id(22)).unwrap().status, JobStatus::Error);
    assert_eq!(engine.jobs().len(), 3);

    let second = engine.apply_recovery(&bot, &thread, &jobs, &open);
    assert_eq!(second.cancelled_jobs, vec![call_id(20)]);
    assert_eq!(engine.jobs().len(), 3);
    assert!(engine.take_emissions().is_empty());
}

#[test]
fn extension_restore_reads_opaque_ledger_rows_without_emitting_events() {
    use agos_domain::JsonValue;
    use agos_thread::{ExtensionRuntime, RestoreCtx};
    use agos_tools::{MemoryHookLedger, MemoryIdempotencyGuard, ToolRuntime};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let bot = BotId::parse("bot_018f0000-0000-7000-8000-000000000031").unwrap();
    let thread = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000031").unwrap();
    let ledger = Arc::new(MemoryHookLedger::new());
    let job_id = call_id(30);
    let payload = JsonValue::Object(BTreeMap::from([
        ("kind".to_owned(), JsonValue::String("job".to_owned())),
        (
            "job_id".to_owned(),
            JsonValue::String(job_id.as_str().to_owned()),
        ),
        (
            "call_id".to_owned(),
            JsonValue::String(job_id.as_str().to_owned()),
        ),
        (
            "turn_id".to_owned(),
            JsonValue::String(turn_id().as_str().to_owned()),
        ),
        (
            "reply_message_id".to_owned(),
            JsonValue::String(message_id(30).as_str().to_owned()),
        ),
        (
            "tool_name".to_owned(),
            JsonValue::String("fake_shell".to_owned()),
        ),
        ("job_type".to_owned(), JsonValue::String("shell".to_owned())),
        ("status".to_owned(), JsonValue::String("running".to_owned())),
        (
            "notification_id".to_owned(),
            JsonValue::String(message_id(130).as_str().to_owned()),
        ),
        ("background".to_owned(), JsonValue::Bool(true)),
        ("notification_active".to_owned(), JsonValue::Bool(true)),
    ]));
    ledger.insert(&bot, &thread, "agos-tools", "job-30", payload);
    let runtime = ToolRuntime::with_ports(
        Arc::new(MemoryIdempotencyGuard::new()),
        Some(ledger as Arc<dyn agos_tools::HookLedgerSource>),
    );
    let ctx = RestoreCtx {
        bot_id: bot.clone(),
        thread_id: thread.clone(),
        head_segment_id: None,
        fork: None,
        ledger: None,
    };
    runtime.restore_thread(&ctx).unwrap();
    let engine = runtime.engine();
    let restored = engine.job(&job_id).expect("ledger job restored");
    assert_eq!(restored.status, JobStatus::Cancelled);
    assert_eq!(restored.thread_id, thread);
    assert_eq!(restored.notification_state.as_str(), "pending");
    assert!(engine.take_emissions().is_empty());
    runtime.restore_thread(&ctx).unwrap();
    assert_eq!(engine.jobs().len(), 1);
    assert!(engine.take_emissions().is_empty());
}

#[test]
fn inv_pers_8_recovered_pending_notification_is_admitted_delivered_and_pruned() {
    // INV-PERS-8: recovered pending notifications keep a wake=false item and
    // can be confirmed delivered after kernel re-enqueue, then reclaimed.
    use agos_domain::ThreadId;
    use agos_tools::{RetentionPolicy, ToolNotificationState};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let bot = BotId::parse("bot_018f0000-0000-7000-8000-000000000032").unwrap();
    let thread = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000032").unwrap();
    let engine = ToolEngine::with_retention(
        Arc::new(agos_domain::DeterministicIdGenerator::new(
            1_700_000_000_000,
        )),
        RetentionPolicy::new(0, 0, 0),
    );
    let recovered_job = job(40, JobStatus::Running, true, true);
    let notification_id = recovered_job.notification_id.clone().unwrap();
    engine.apply_recovery(&bot, &thread, std::slice::from_ref(&recovered_job), &[]);
    let restored = engine.job(&recovered_job.job_id).expect("pending retained");
    assert_eq!(restored.status, JobStatus::Cancelled);
    assert_eq!(restored.notification_state, ToolNotificationState::Pending);
    let record = engine
        .notification(&notification_id)
        .expect("pending notification retained");
    assert_eq!(record.state, ToolNotificationState::Pending);
    assert!(!record.wake);
    let item = record.item.expect("rebuilt inbox item");
    assert_eq!(item.id, notification_id);
    assert!(!item.wake);
    assert!(engine.pending_notifications().len() == 1);
    assert!(engine.mark_notification_admitted(&notification_id));
    assert_eq!(
        engine.notification(&notification_id).unwrap().state,
        ToolNotificationState::Admitted
    );
    assert!(engine.mark_notification_delivered(&notification_id));
    // Zero retention capacity reclaims resolved recovered records.
    assert_eq!(engine.retained_counts(), (0, 0, 0));
    assert!(engine.job(&recovered_job.job_id).is_none());
    assert!(engine.notification(&notification_id).is_none());

    // Exact delivered/consumed states are rebuilt when provided by the kernel.
    let mut states = BTreeMap::new();
    let mut delivered_job = job(41, JobStatus::Completed, true, true);
    delivered_job.notification_active = false;
    let mut consumed_job = job(42, JobStatus::Running, true, true);
    consumed_job.notification_active = false;
    states.insert(
        delivered_job.notification_id.clone().unwrap(),
        ToolNotificationState::Delivered,
    );
    states.insert(
        consumed_job.notification_id.clone().unwrap(),
        ToolNotificationState::ConsumedByWait,
    );
    let detailed = ToolEngine::new();
    detailed.apply_recovery_with_notification_states(
        &bot,
        &thread,
        &[delivered_job.clone(), consumed_job.clone()],
        &[],
        &states,
    );
    assert_eq!(
        detailed
            .job(&delivered_job.job_id)
            .unwrap()
            .notification_state,
        ToolNotificationState::Delivered
    );
    assert_eq!(
        detailed
            .job(&consumed_job.job_id)
            .unwrap()
            .notification_state,
        ToolNotificationState::ConsumedByWait
    );
    assert!(detailed.pending_notifications().is_empty());
    // Without an explicit state, active=false terminal records are not pending.
    let fallback = ToolEngine::new();
    let mut fallback_job = job(43, JobStatus::Completed, true, true);
    fallback_job.notification_active = false;
    fallback.apply_recovery(&bot, &thread, std::slice::from_ref(&fallback_job), &[]);
    assert_eq!(
        fallback
            .job(&fallback_job.job_id)
            .unwrap()
            .notification_state,
        ToolNotificationState::Delivered
    );
    assert!(fallback.pending_notifications().is_empty());
}
