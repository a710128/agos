//! Bounded engine retention tests (jobs, notifications, subagents).
#![allow(missing_docs)]

use agos_domain::{
    BotId, DeterministicIdGenerator, JobStatus, JobType, JsonValue, MessageId, ThreadId,
    ToolCallId, TurnId,
};
use agos_tools::{
    JobCompletion, JobCreate, RetentionPolicy, SubagentStatus, ToolEngine, WaitStatus,
};
use std::sync::Arc;
use std::time::Duration;

fn call_id(n: u128) -> ToolCallId {
    ToolCallId::parse(format!("call_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn message_id(n: u128) -> MessageId {
    MessageId::parse(format!("msg_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn thread_id(n: u128) -> ThreadId {
    ThreadId::parse(format!("thr_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn bot_id() -> BotId {
    BotId::parse("bot_018f0000-0000-7000-8000-000000000060").unwrap()
}

fn engine(policy: RetentionPolicy) -> ToolEngine {
    ToolEngine::with_retention(
        Arc::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        policy,
    )
}

fn create(
    engine: &ToolEngine,
    n: u128,
    thread: &ThreadId,
    background: bool,
    notification_id: Option<MessageId>,
    child: Option<ThreadId>,
) -> ToolCallId {
    let job_id = call_id(n);
    engine
        .create_job(JobCreate {
            job_id: job_id.clone(),
            call_id: job_id.clone(),
            bot_id: bot_id(),
            thread_id: thread.clone(),
            turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000001").unwrap(),
            reply_message_id: message_id(n),
            tool_name: "tool".to_owned(),
            job_type: JobType::Shell,
            input: JsonValue::Null,
            background,
            child_thread_id: child,
            notification_id,
        })
        .expect("create job");
    job_id
}

#[test]
fn terminal_jobs_are_bounded_and_newest_retained_while_running_stays() {
    let thread = thread_id(1);
    let engine = engine(RetentionPolicy::new(3, 3, 3));
    for n in 1..=30u128 {
        let job_id = create(&engine, n, &thread, false, None, None);
        assert!(engine.complete_job(
            &job_id,
            JobCompletion::Completed(agos_thread::ToolExecution::ok(format!("out-{n}")))
        ));
    }
    let (jobs, notifications, subagents) = engine.retained_counts();
    assert_eq!(jobs, 3);
    assert_eq!(notifications, 0);
    assert_eq!(subagents, 0);
    assert!(engine.job(&call_id(1)).is_none());
    let newest = engine.job(&call_id(30)).expect("newest retained");
    assert_eq!(newest.status, JobStatus::Completed);
    assert_eq!(newest.output.as_deref(), Some("out-30"));

    // Running Jobs are never reclaimed even with zero retention capacity.
    let zero = engine_zero();
    let running = create(&zero, 100, &thread, false, None, None);
    for n in 101..=105u128 {
        let job_id = create(&zero, n, &thread, false, None, None);
        assert!(zero.complete_job(
            &job_id,
            JobCompletion::Completed(agos_thread::ToolExecution::ok("x"))
        ));
    }
    assert_eq!(zero.retained_counts().0, 1);
    assert_eq!(
        zero.job(&running).expect("running kept").status,
        JobStatus::Running
    );
    assert!(zero.complete_job(
        &running,
        JobCompletion::Completed(agos_thread::ToolExecution::ok("done"))
    ));
    assert_eq!(zero.retained_counts().0, 0);
    assert!(zero.job(&running).is_none());
}

fn engine_zero() -> ToolEngine {
    engine(RetentionPolicy::new(0, 0, 0))
}

#[test]
fn unresolved_notifications_are_retained_until_delivered_then_pruned() {
    let thread = thread_id(2);
    let engine = engine(RetentionPolicy::new(2, 2, 2));
    for n in 1..=6u128 {
        let notification_id = message_id(100 + n);
        let job_id = create(&engine, n, &thread, true, Some(notification_id), None);
        assert!(engine.complete_job(
            &job_id,
            JobCompletion::Completed(agos_thread::ToolExecution::ok(format!("n-{n}")))
        ));
    }
    // Pending/admitted notifications and their Jobs are must-retain records.
    let (jobs, notifications, _) = engine.retained_counts();
    assert_eq!(jobs, 6);
    assert_eq!(notifications, 6);
    assert!(engine.pending_notifications().is_empty());
    assert_eq!(engine.notifications_for_thread(&thread).len(), 6);

    for n in 1..=6u128 {
        assert!(engine.mark_notification_delivered(&message_id(100 + n)));
        assert!(engine.retained_counts().0 <= 6);
        assert!(engine.retained_counts().1 <= 6);
    }
    let (jobs, notifications, _) = engine.retained_counts();
    assert_eq!(jobs, 2);
    assert_eq!(notifications, 2);
    assert!(engine.job(&call_id(1)).is_none());
    assert!(engine.job(&call_id(6)).is_some());
    assert!(engine.notification(&message_id(101)).is_none());
    assert_eq!(
        engine.notification(&message_id(106)).unwrap().state,
        agos_tools::ToolNotificationState::Delivered
    );
    // Duplicate confirmation after eviction is a no-op.
    assert!(!engine.mark_notification_delivered(&message_id(103)));
}

#[test]
fn terminal_subagent_records_are_bounded_without_breaking_waits() {
    let thread = thread_id(3);
    let engine = engine(RetentionPolicy::new(2, 2, 2));
    for n in 1..=12u128 {
        let child = thread_id(1000 + n);
        let job_id = call_id(200 + n);
        engine
            .register_subagent_child(thread.clone(), bot_id(), child.clone(), job_id.clone())
            .unwrap();
        create(&engine, 200 + n, &thread, false, None, Some(child.clone()));
        assert!(engine.complete_subagent(&child, &format!("result-{n}")));
        assert!(engine.complete_job(
            &job_id,
            JobCompletion::Completed(agos_thread::ToolExecution::ok(format!("result-{n}")))
        ));
    }
    let (jobs, notifications, subagents) = engine.retained_counts();
    assert_eq!(jobs, 2);
    assert_eq!(notifications, 0);
    assert_eq!(subagents, 2);
    assert!(engine.subagent(&thread_id(1001)).is_none());
    let newest = engine
        .subagent(&thread_id(1012))
        .expect("newest child retained");
    assert_eq!(newest.status, SubagentStatus::Completed);
    assert_eq!(newest.output.as_deref(), Some("result-12"));
}

#[test]
fn active_waits_protect_terminal_results_from_pruning() {
    let thread = thread_id(4);
    let engine = engine_zero();
    let job_id = create(&engine, 300, &thread, false, None, None);
    let wait_call = call_id(999);
    let wait_engine = engine.clone();
    let wait_thread = thread.clone();
    let wait_job_id = job_id.clone();
    let waiter = std::thread::spawn(move || {
        wait_engine
            .wait_job(&wait_thread, &wait_call, &wait_job_id, Some(5000), None)
            .expect("wait result")
    });
    assert!(engine.wait_for_job_waiters(&job_id, 1, Duration::from_secs(5)));
    assert!(engine.complete_job(
        &job_id,
        JobCompletion::Completed(agos_thread::ToolExecution::ok("protected"))
    ));
    // Still retained while the waiter has not consumed its result.
    assert!(engine.job(&job_id).is_some());
    let result = waiter.join().unwrap();
    assert_eq!(result.status, WaitStatus::Ok);
    assert_eq!(result.execution.as_ref().unwrap().content, "protected");
    // Once all active waits leave, the zero-capacity policy reclaims the record.
    assert!(engine.job(&job_id).is_none());
}
