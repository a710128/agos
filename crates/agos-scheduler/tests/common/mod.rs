//! Shared deterministic helpers for scheduler tests.
//!
//! Spec: docs/architecture/scheduler.md

#![allow(dead_code)]

use agos_domain::{BotId, ThreadId, TurnId};
use agos_scheduler::{DispatchRequest, ModelCompletion, Scheduler, SchedulerConfig, TurnRequest};

pub fn bot_id(n: u64) -> BotId {
    format!("bot_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")
        .parse()
        .expect("valid bot id")
}

pub fn thread_id(n: u64) -> ThreadId {
    format!("thr_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")
        .parse()
        .expect("valid thread id")
}

pub fn turn_id(n: u64) -> TurnId {
    format!("turn_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")
        .parse()
        .expect("valid turn id")
}

pub fn turn_req(n: u64) -> TurnRequest {
    TurnRequest {
        turn_id: turn_id(n),
        driver: "mock".to_owned(),
        model: "mock".to_owned(),
    }
}

pub fn turn_req_for(n: u64, driver: &str, model: &str) -> TurnRequest {
    TurnRequest {
        turn_id: turn_id(n),
        driver: driver.to_owned(),
        model: model.to_owned(),
    }
}

pub fn scheduler_with(config: SchedulerConfig) -> Scheduler {
    Scheduler::new(config).expect("valid scheduler config")
}

pub fn add_root(scheduler: &mut Scheduler, bot_n: u64, thread_n: u64, priority: u8) -> ThreadId {
    let bot = bot_id(bot_n);
    scheduler.register_bot(bot.clone(), priority).unwrap();
    let thread = thread_id(thread_n);
    scheduler
        .register_root_thread(thread.clone(), &bot)
        .unwrap();
    thread
}

pub fn add_root_under_bot(scheduler: &mut Scheduler, bot_n: u64, thread_n: u64) -> ThreadId {
    let thread = thread_id(thread_n);
    scheduler
        .register_root_thread(thread.clone(), &bot_id(bot_n))
        .unwrap();
    thread
}

pub fn add_child(
    scheduler: &mut Scheduler,
    parent: &ThreadId,
    thread_n: u64,
    priority: Option<u8>,
) -> ThreadId {
    let thread = thread_id(thread_n);
    scheduler
        .register_subthread(thread.clone(), parent, priority)
        .unwrap();
    thread
}

pub fn dispatch_for(scheduler: &mut Scheduler, thread: &ThreadId, now_ms: u64) -> DispatchRequest {
    scheduler
        .dispatch_ready(now_ms)
        .into_iter()
        .find(|dispatch| &dispatch.thread_id == thread)
        .expect("thread should be dispatched")
}

pub fn put_in_tools(
    scheduler: &mut Scheduler,
    thread: &ThreadId,
    turn_n: u64,
    continuation_n: u64,
    call_ids: &[&str],
    now_ms: u64,
) {
    scheduler
        .enqueue_turn(thread, turn_req(turn_n), now_ms)
        .unwrap();
    let dispatch = dispatch_for(scheduler, thread, now_ms);
    let outcome = scheduler.complete_model_success(
        dispatch.request_id,
        ModelCompletion::ToolCalls {
            continuation: turn_req(continuation_n),
            tool_calls: call_ids.iter().map(|call| (*call).to_owned()).collect(),
        },
        now_ms,
    );
    assert!(outcome.applied);
    assert!(outcome.released_slot);
}

pub fn start_running(
    scheduler: &mut Scheduler,
    thread: &ThreadId,
    turn_n: u64,
    now_ms: u64,
) -> DispatchRequest {
    scheduler
        .enqueue_turn(thread, turn_req(turn_n), now_ms)
        .unwrap();
    dispatch_for(scheduler, thread, now_ms)
}

pub fn put_in_retry_wait(
    scheduler: &mut Scheduler,
    thread: &ThreadId,
    turn_n: u64,
    now_ms: u64,
    retry_after_ms: Option<u64>,
) {
    let dispatch = start_running(scheduler, thread, turn_n, now_ms);
    let outcome = scheduler.report_model_retryable_failure(
        dispatch.request_id,
        agos_scheduler::RetryFailureReport {
            error: agos_scheduler::RetryErrorInfo {
                agos_code: "temporary".to_owned(),
                message: "temporary failure".to_owned(),
            },
            retry_after_ms,
            is_timeout: false,
        },
        now_ms,
    );
    assert!(matches!(
        outcome,
        agos_scheduler::RetryFailureOutcome::Scheduled { .. }
    ));
}
