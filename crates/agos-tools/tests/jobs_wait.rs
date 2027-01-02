//! Job, wait, subagent, notification, and recovery tests using test-support fakes.
#![cfg(feature = "test-support")]
#![allow(missing_docs)]

use agos_domain::{
    BotId, ContentBlock, Delivery, EventEnvelope, EventPayload, HistorySegment, ItemType,
    JobStatus, JobType, JsonValue, LogicalHistory, Message, MessageId, MessageSource, Provenance,
    SegmentId, ThreadId, Timestamp, ToolCallId, TurnId,
};
use agos_thread::{
    ContextHook, Durability, HookHost, Ownership, SpecialBoundary, TaskBudgets, TaskContext,
    ThreadHost, ToolCallRequest, ToolName, ToolPolicy, ToolSource, Waitability, WakeCtx,
};
use agos_tools::fakes::{FakeHost, register_fake_shell, register_fake_subagent};
use agos_tools::{
    DispatchEnv, DispatchOptions, RetentionPolicy, SubagentOutcome, ToolEmission, ToolRuntime,
    WaitStatus, complete_subagent_for_kernel, register_subagent_tool, register_wait_tool,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn thread_id(n: u128) -> ThreadId {
    ThreadId::parse(format!("thr_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn bot_id() -> BotId {
    BotId::parse("bot_018f0000-0000-7000-8000-000000000040").unwrap()
}

fn call_id(n: u128) -> ToolCallId {
    ToolCallId::parse(format!("call_018f0000-0000-7000-8000-{n:012}")).unwrap()
}

fn task(thread: &ThreadId) -> TaskContext {
    TaskContext {
        bot_id: bot_id(),
        thread_id: thread.clone(),
        base_priority: 128,
        durability: Durability::Durable,
        ownership: Ownership::BotRootDetached,
        tool_policy: ToolPolicy::All,
        task_tag: None,
        budgets: TaskBudgets::default(),
        origin: agos_domain::ThreadOrigin::User,
    }
}

fn call(n: u128, name: &str, input: JsonValue) -> ToolCallRequest {
    let id = call_id(n);
    ToolCallRequest {
        call_id: id.clone(),
        turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000001").unwrap(),
        reply_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000001").unwrap(),
        provider_call_id: None,
        tool_name: ToolName::new(name),
        input,
        idempotency_key: id.as_str().to_owned(),
        attempt: 1,
    }
}

fn object(entries: &[(&str, JsonValue)]) -> JsonValue {
    JsonValue::Object(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

fn shell_input(command: &str, background: bool) -> JsonValue {
    object(&[
        ("command", JsonValue::String(command.to_owned())),
        ("background", JsonValue::Bool(background)),
    ])
}

fn host_env(host: &Arc<FakeHost>) -> DispatchEnv {
    let thread_host: Arc<dyn ThreadHost> = host.clone();
    let hook_host: Arc<dyn HookHost> = host.clone();
    DispatchEnv::new()
        .with_host(thread_host)
        .with_hook_host(hook_host)
}

fn result_field<'a>(execution: &'a agos_thread::ToolExecution, key: &str) -> Option<&'a JsonValue> {
    match execution.result.as_ref() {
        Some(JsonValue::Object(map)) => map.get(key),
        _ => None,
    }
}

fn result_status(execution: &agos_thread::ToolExecution) -> Option<&str> {
    match result_field(execution, "status") {
        Some(JsonValue::String(status)) => Some(status.as_str()),
        _ => None,
    }
}

fn event_payloads(emissions: &[ToolEmission]) -> Vec<&EventPayload> {
    emissions
        .iter()
        .filter_map(|emission| match emission {
            ToolEmission::Event { payload, .. } => Some(payload),
            ToolEmission::Notification { .. } => None,
        })
        .collect()
}

fn notification_items(emissions: &[ToolEmission]) -> Vec<(ThreadId, agos_domain::InboxItem)> {
    emissions
        .iter()
        .filter_map(|emission| match emission {
            ToolEmission::Notification {
                thread_id, item, ..
            } => Some((thread_id.clone(), item.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn background_job_notification_only_owner_and_wait_consumption_is_single_shot() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    register_wait_tool(&mut runtime);
    let owner = thread_id(1);
    let other = thread_id(2);
    let engine = runtime.engine();
    shell.schedule_block();
    let dispatch = runtime
        .dispatch(
            call(1, "fake_shell", shell_input("echo hi", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .expect("background dispatch");
    assert_eq!(result_status(&dispatch), Some("running"));
    assert_eq!(
        result_field(&dispatch, "job_id"),
        Some(&JsonValue::String(call_id(1).as_str().to_owned()))
    );
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let start_emissions = engine.take_emissions();
    assert_eq!(start_emissions.len(), 1);
    match &start_emissions[0] {
        ToolEmission::Event {
            thread_id, payload, ..
        } => {
            assert_eq!(thread_id, &owner);
            match payload {
                EventPayload::JobStarted(payload) => {
                    assert_eq!(payload.job_id, call_id(1));
                    assert_eq!(payload.call_id, call_id(1));
                    assert_eq!(payload.tool_name, "fake_shell");
                    assert_eq!(payload.job_type, JobType::Shell);
                    assert!(payload.background);
                    assert!(payload.notification_id.is_some());
                }
                other => panic!("expected job.started, got {other:?}"),
            }
        }
        other => panic!("expected event, got {other:?}"),
    }
    assert!(shell.release_next(Some("hello-out".to_owned())));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let job = engine.job(&call_id(1)).unwrap();
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.output.as_deref(), Some("hello-out"));
    let notification_id = job.notification_id.clone().unwrap();
    assert_eq!(job.notification_state.as_str(), "admitted");
    let finish_emissions = engine.take_emissions();
    let payloads = event_payloads(&finish_emissions);
    match payloads.first() {
        Some(EventPayload::JobCompleted(payload)) => {
            assert_eq!(payload.status, JobStatus::Completed);
            assert_eq!(payload.output.as_deref(), Some("hello-out"));
            assert!(payload.error.is_none());
            assert!(payload.notification_suppressed_by_wait.is_none());
        }
        other => panic!("expected job.completed, got {other:?}"),
    }
    let notifications = notification_items(&finish_emissions);
    assert_eq!(notifications.len(), 1);
    assert_eq!(notifications[0].0, owner);
    let item = &notifications[0].1;
    assert_eq!(item.id, notification_id);
    assert_eq!(item.item_type, ItemType::Synthetic);
    assert_eq!(item.delivery, Delivery::Steer);
    assert!(item.wake);
    assert!(item.content.iter().any(|block| matches!(
        block,
        ContentBlock::Special(special)
            if special.kind == agos_domain::SpecialKind::JobNotification
                && serde_json::to_string(&special.to_json_value())
                    .unwrap_or_default()
                    .contains("hello-out")
    )));
    assert!(engine.notifications_for_thread(&other).is_empty());
    assert_eq!(engine.notifications_for_thread(&owner).len(), 1);
    assert!(engine.mark_notification_delivered(&notification_id));
    assert!(!engine.mark_notification_delivered(&notification_id));
    assert_eq!(
        engine.job(&call_id(1)).unwrap().notification_state.as_str(),
        "delivered"
    );

    // A second background job is consumed once by wait.
    shell.schedule_block();
    runtime
        .dispatch(
            call(2, "fake_shell", shell_input("second", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(2, Duration::from_secs(5)));
    shell.release_next(Some("second-out".to_owned()));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let _ = engine.take_emissions();
    let wait_call = call_id(3);
    let wait_result = engine
        .wait_job(&owner, &wait_call, &call_id(2), Some(1000), None)
        .expect("wait own job");
    assert_eq!(wait_result.status, WaitStatus::Ok);
    assert_eq!(
        wait_result.execution.as_ref().unwrap().content,
        "second-out"
    );
    assert_eq!(
        engine.job(&call_id(2)).unwrap().notification_state.as_str(),
        "consumed_by_wait"
    );
    let consumed = engine.take_emissions();
    let consumed_payloads = event_payloads(&consumed);
    assert_eq!(consumed_payloads.len(), 2);
    match consumed_payloads[0] {
        EventPayload::JobWaitConsumed(payload) => {
            assert_eq!(payload.job_id, call_id(2));
            assert_eq!(payload.wait_call_ids, vec![wait_call.clone()]);
            assert!(payload.notification_id.is_some());
        }
        other => panic!("expected job.wait_consumed first, got {other:?}"),
    }
    match consumed_payloads[1] {
        EventPayload::InboxCancelled(payload) => {
            assert_eq!(
                payload.inbox_id,
                engine.job(&call_id(2)).unwrap().notification_id.unwrap()
            );
            assert_eq!(payload.reason, agos_domain::InboxCancelReason::WaitConsumed);
        }
        other => panic!("expected inbox.cancelled second, got {other:?}"),
    }
    assert_eq!(notification_items(&consumed).len(), 0);
    // Re-waiting returns the shared result but never emits duplicate events.
    let again = engine
        .wait_job(&owner, &call_id(4), &call_id(2), Some(0), None)
        .unwrap();
    assert_eq!(again.status, WaitStatus::Ok);
    assert_eq!(again.execution.as_ref().unwrap().content, "second-out");
    assert!(engine.take_emissions().is_empty());
    let owner_records = engine.notifications_for_thread(&owner);
    assert_eq!(owner_records.len(), 2);
    let consumed_record = owner_records
        .iter()
        .find(|record| record.inbox_id == engine.job(&call_id(2)).unwrap().notification_id.unwrap())
        .unwrap();
    assert_eq!(consumed_record.state.as_str(), "consumed_by_wait");
}

#[test]
fn wait_tool_timeout_keeps_job_running_and_terminal_wins_over_timeout() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    register_wait_tool(&mut runtime);
    let owner = thread_id(10);
    let other = thread_id(11);
    let engine = runtime.engine();
    shell.schedule_block();
    runtime
        .dispatch(
            call(10, "fake_shell", shell_input("slow", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let _ = engine.take_emissions();

    let timeout_input = object(&[
        ("job_id", JsonValue::String(call_id(10).as_str().to_owned())),
        ("timeout_ms", JsonValue::Integer(20)),
    ]);
    let timeout = runtime
        .dispatch(
            call(11, "wait", timeout_input),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(result_status(&timeout), Some("timeout"));
    assert!(!timeout.is_error);
    let job = engine.job(&call_id(10)).unwrap();
    assert_eq!(job.status, JobStatus::Running);
    assert!(job.background);
    assert_eq!(job.notification_state.as_str(), "pending");
    assert_eq!(shell.active_count(), 1);
    assert!(engine.take_emissions().is_empty());

    // Cross-thread job wait is rejected without leaking or consuming anything.
    let rejected = runtime
        .dispatch(
            call(
                12,
                "wait",
                object(&[("job_id", JsonValue::String(call_id(10).as_str().to_owned()))]),
            ),
            &task(&other),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(rejected.agos_code.as_deref(), Some("wait_rejected"));
    assert_eq!(
        engine
            .job(&call_id(10))
            .unwrap()
            .notification_state
            .as_str(),
        "pending"
    );

    // Release the job and confirm terminal state wins even with timeout_ms=0.
    assert!(shell.release_next(Some("late".to_owned())));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let _ = engine.take_emissions();
    let terminal = runtime
        .dispatch(
            call(
                13,
                "wait",
                object(&[
                    ("job_id", JsonValue::String(call_id(10).as_str().to_owned())),
                    ("timeout_ms", JsonValue::Integer(0)),
                ]),
            ),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(result_status(&terminal), Some("ok"));
    assert!(terminal.content.contains("late"));
    assert_eq!(
        engine
            .job(&call_id(10))
            .unwrap()
            .notification_state
            .as_str(),
        "consumed_by_wait"
    );
}

#[test]
fn concurrent_waits_share_result_and_notify_once_without_synthetic_notification() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    register_wait_tool(&mut runtime);
    let owner = thread_id(20);
    let engine = runtime.engine();
    shell.schedule_block();
    runtime
        .dispatch(
            call(20, "fake_shell", shell_input("parallel", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let _ = engine.take_emissions();
    let runtime = Arc::new(runtime);
    let env = Arc::new(env);
    let mut handles = Vec::new();
    for n in [21u128, 22] {
        let runtime = Arc::clone(&runtime);
        let env = Arc::clone(&env);
        let owner = owner.clone();
        handles.push(std::thread::spawn(move || {
            runtime
                .dispatch(
                    call(
                        n,
                        "wait",
                        object(&[
                            ("job_id", JsonValue::String(call_id(20).as_str().to_owned())),
                            ("timeout_ms", JsonValue::Integer(5000)),
                        ]),
                    ),
                    &task(&owner),
                    env.as_ref(),
                    DispatchOptions::default(),
                )
                .expect("concurrent wait")
        }));
    }
    assert!(engine.wait_for_job_waiters(&call_id(20), 2, Duration::from_secs(5)));
    assert!(shell.release_next(Some("shared".to_owned())));
    for handle in handles {
        let execution = handle.join().unwrap();
        assert_eq!(result_status(&execution), Some("ok"));
        assert!(execution.content.contains("shared"));
    }
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let emissions = engine.take_emissions();
    let wait_consumed: Vec<_> = event_payloads(&emissions)
        .into_iter()
        .filter_map(|payload| match payload {
            EventPayload::JobWaitConsumed(payload) => Some(payload.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(wait_consumed.len(), 1);
    assert_eq!(wait_consumed[0].wait_call_ids.len(), 2);
    let mut sorted = wait_consumed[0].wait_call_ids.clone();
    sorted.sort();
    assert_eq!(sorted, wait_consumed[0].wait_call_ids);
    assert_eq!(notification_items(&emissions).len(), 0);
    assert_eq!(
        engine
            .job(&call_id(20))
            .unwrap()
            .notification_state
            .as_str(),
        "consumed_by_wait"
    );
}

#[test]
fn foreground_job_background_conversion_returns_running_and_keeps_work() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    let owner = thread_id(30);
    let engine = runtime.engine();
    shell.schedule_block();
    let runtime = Arc::new(runtime);
    let env = Arc::new(env);
    let dispatch_runtime = Arc::clone(&runtime);
    let dispatch_env = Arc::clone(&env);
    let dispatch_owner = owner.clone();
    let handle = std::thread::spawn(move || {
        dispatch_runtime.dispatch(
            call(30, "fake_shell", shell_input("foreground", false)),
            &task(&dispatch_owner),
            dispatch_env.as_ref(),
            DispatchOptions::default(),
        )
    });
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    assert!(!engine.job(&call_id(30)).unwrap().background);
    let outcome = runtime.background_thread(&owner);
    assert_eq!(outcome.backgrounded, vec![call_id(30)]);
    assert!(runtime.background_thread(&owner).backgrounded.is_empty());
    let foreground = handle.join().unwrap().expect("converted call result");
    assert_eq!(result_status(&foreground), Some("running"));
    let job = engine.job(&call_id(30)).unwrap();
    assert!(job.background);
    assert!(job.converted_from_foreground);
    assert_eq!(job.status, JobStatus::Running);
    assert_eq!(job.notification_state.as_str(), "pending");
    let conversion = engine.take_emissions();
    assert!(event_payloads(&conversion).iter().any(|payload| matches!(
        payload,
        EventPayload::JobBackgrounded(payload)
            if payload.job_id == call_id(30) && !payload.notification_id.as_str().is_empty()
    )));
    assert!(shell.release_next(Some("kept-work".to_owned())));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let finish = engine.take_emissions();
    assert_eq!(notification_items(&finish).len(), 1);
    assert_eq!(notification_items(&finish)[0].0, owner);
    assert_eq!(
        engine.job(&call_id(30)).unwrap().status,
        JobStatus::Completed
    );

    // Ordinary foreground waitable completion does not allocate a notification.
    let mut runtime2 = ToolRuntime::new();
    let shell2 = register_fake_shell(&mut runtime2);
    shell2.schedule_complete(Some("fast".to_owned()));
    let result = runtime2
        .dispatch(
            call(31, "fake_shell", shell_input("fast", false)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(result.content, "fast");
    let job2 = runtime2.engine().job(&call_id(31)).unwrap();
    assert_eq!(job2.status, JobStatus::Completed);
    assert!(!job2.background);
    assert!(job2.notification_id.is_none());
    assert!(runtime2.engine().notifications().is_empty());
}

#[test]
fn cancel_job_cooperative_late_result_dropped_and_recovery_notification_wake_false() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    let owner = thread_id(40);
    let engine = runtime.engine();
    shell.schedule_block();
    runtime
        .dispatch(
            call(40, "fake_shell", shell_input("cancel me", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let _ = engine.take_emissions();
    assert!(engine.cancel_job(&call_id(40), "user cancelled"));
    assert!(!engine.cancel_job(&call_id(40), "duplicate"));
    assert!(shell.wait_cancelled(1, Duration::from_secs(5)));
    assert!(shell.wait_idle(Duration::from_secs(5)));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let emissions = engine.take_emissions();
    let completed: Vec<_> = event_payloads(&emissions)
        .into_iter()
        .filter_map(|payload| match payload {
            EventPayload::JobCompleted(payload) => Some(payload.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, JobStatus::Cancelled);
    assert_eq!(shell.cancelled_count(), 1);
    let notifications = notification_items(&emissions);
    assert_eq!(notifications.len(), 1);
    assert!(notifications[0].1.wake);
    // INV-MOD-4: late result after cancellation is discarded and completes nothing.
    assert!(!shell.release_next(Some("late".to_owned())));
    assert!(engine.take_emissions().is_empty());
    let cancelled_wait = engine
        .wait_job(&owner, &call_id(41), &call_id(40), Some(1000), None)
        .unwrap();
    assert_eq!(cancelled_wait.status, WaitStatus::Error);
    assert_eq!(
        cancelled_wait
            .error
            .as_ref()
            .and_then(|e| e.agos_code.as_deref()),
        Some("cancelled")
    );

    // Recovery cancellation emits exactly one wake=false notification.
    let mut runtime2 = ToolRuntime::new();
    let shell2 = register_fake_shell(&mut runtime2);
    let engine2 = runtime2.engine();
    shell2.schedule_block();
    runtime2
        .dispatch(
            call(42, "fake_shell", shell_input("recover", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell2.wait_entered(1, Duration::from_secs(5)));
    let _ = engine2.take_emissions();
    assert_eq!(
        engine2.cancel_thread_jobs(&owner, "cancelled by recovery", false),
        vec![call_id(42)]
    );
    assert!(
        engine2
            .cancel_thread_jobs(&owner, "cancelled by recovery", false)
            .is_empty()
    );
    assert!(shell2.wait_cancelled(1, Duration::from_secs(5)));
    assert!(shell2.wait_idle(Duration::from_secs(5)));
    assert!(matches!(
        engine2.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let recovery = engine2.take_emissions();
    let notifications = notification_items(&recovery);
    assert_eq!(notifications.len(), 1);
    assert!(!notifications[0].1.wake);
    assert_eq!(
        notifications[0]
            .1
            .metadata
            .as_ref()
            .and_then(|metadata| match metadata {
                JsonValue::Object(map) => map.get("notice"),
                _ => None,
            }),
        Some(&JsonValue::String("job_cancelled".to_owned()))
    );
    assert_eq!(notification_items(&engine2.take_emissions()).len(), 0);
    assert_eq!(engine2.jobs_for_thread(&owner).len(), 1);
}

#[test]
fn fake_subagent_wait_child_notification_and_cross_thread_rejection() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let controller = register_fake_subagent(&mut runtime);
    register_wait_tool(&mut runtime);
    let parent = thread_id(50);
    let sibling = thread_id(51);
    let engine = runtime.engine();
    controller.schedule_block();
    let running = runtime
        .dispatch(
            call(
                50,
                "fake_subagent",
                object(&[("prompt", JsonValue::String("go".to_owned()))]),
            ),
            &task(&parent),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert_eq!(result_status(&running), Some("running"));
    assert!(controller.wait_children(1, Duration::from_secs(5)));
    let child = controller.child_ids()[0].clone();
    let job = engine.job(&call_id(50)).unwrap();
    assert_eq!(job.job_type, JobType::Subagent);
    assert_eq!(job.child_thread_id.as_ref(), Some(&child));
    let started = engine.take_emissions();
    match &started[0] {
        ToolEmission::Event {
            payload: EventPayload::JobStarted(payload),
            ..
        } => {
            assert_eq!(payload.child_thread_id.as_ref(), Some(&child));
            assert_eq!(payload.job_type, JobType::Subagent);
            assert!(payload.notification_id.is_some());
        }
        other => panic!("expected job.started, got {other:?}"),
    }

    // Non-parent (sibling/other) waits are rejected with no wait edge created.
    let rejected = runtime
        .dispatch(
            call(
                51,
                "wait",
                object(&[
                    (
                        "child_thread_id",
                        JsonValue::String(child.as_str().to_owned()),
                    ),
                    ("timeout_ms", JsonValue::Integer(1000)),
                ]),
            ),
            &task(&sibling),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(rejected.agos_code.as_deref(), Some("wait_rejected"));
    assert!(host.begin_waits().is_empty());
    assert!(host.end_waits().is_empty());
    assert!(engine.child_waiters(&child).is_empty());
    assert_eq!(
        engine
            .job(&call_id(50))
            .unwrap()
            .notification_state
            .as_str(),
        "pending"
    );

    // Parent wait edge is created, result shared, notification consumed once.
    let runtime = Arc::new(runtime);
    let env = Arc::new(env);
    let wait_runtime = Arc::clone(&runtime);
    let wait_env = Arc::clone(&env);
    let wait_parent = parent.clone();
    let wait_child = child.clone();
    let waiter = std::thread::spawn(move || {
        wait_runtime.dispatch(
            call(
                52,
                "wait",
                object(&[
                    (
                        "child_thread_id",
                        JsonValue::String(wait_child.as_str().to_owned()),
                    ),
                    ("timeout_ms", JsonValue::Integer(5000)),
                ]),
            ),
            &task(&wait_parent),
            wait_env.as_ref(),
            DispatchOptions::default(),
        )
    });
    assert!(engine.wait_for_child_waiters(&child, 1, Duration::from_secs(5)));
    assert_eq!(host.begin_waits().len(), 1);
    assert_eq!(host.begin_waits()[0].0, parent);
    assert_eq!(host.begin_waits()[0].1, child);
    assert!(controller.complete(&child, "sub result"));
    let waited = waiter.join().unwrap().expect("child wait result");
    assert_eq!(result_status(&waited), Some("ok"));
    assert!(waited.content.contains("sub result"));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    assert_eq!(host.end_waits().len(), 1);
    assert!(host.active_wait_calls().is_empty());
    assert_eq!(
        engine.subagent(&child).unwrap().status,
        agos_tools::SubagentStatus::Completed
    );
    assert_eq!(
        engine.job(&call_id(50)).unwrap().status,
        JobStatus::Completed
    );
    let emissions = engine.take_emissions();
    let wait_consumed: Vec<_> = event_payloads(&emissions)
        .into_iter()
        .filter_map(|payload| match payload {
            EventPayload::JobWaitConsumed(payload) => Some(payload.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(wait_consumed.len(), 1);
    assert_eq!(wait_consumed[0].wait_call_ids, vec![call_id(52)]);
    assert_eq!(notification_items(&emissions).len(), 0);
    assert_eq!(
        engine
            .job(&call_id(50))
            .unwrap()
            .notification_state
            .as_str(),
        "consumed_by_wait"
    );
    assert_eq!(engine.notifications_for_thread(&sibling).len(), 0);
    assert_eq!(engine.notifications_for_thread(&parent).len(), 1);
}

#[test]
fn fake_subagent_scripted_complete_fail_cancel_and_host_wait_rejection() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let controller = register_fake_subagent(&mut runtime);
    register_wait_tool(&mut runtime);
    let parent = thread_id(60);
    let engine = runtime.engine();

    controller.schedule_complete("instant");
    let instant = runtime
        .dispatch(
            call(60, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(instant.content, "instant");
    assert_eq!(
        engine.job(&call_id(60)).unwrap().status,
        JobStatus::Completed
    );
    let _ = engine.take_emissions();

    controller.schedule_fail(Some("bad_child"), "child failed");
    let failed = runtime
        .dispatch(
            call(61, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(failed.agos_code.as_deref(), Some("bad_child"));
    let child_failed = controller.child_ids()[1].clone();
    assert_eq!(
        engine.subagent(&child_failed).unwrap().status,
        agos_tools::SubagentStatus::Failed
    );
    assert_eq!(engine.job(&call_id(61)).unwrap().status, JobStatus::Error);
    let _ = engine.take_emissions();

    controller.schedule_block();
    runtime
        .dispatch(
            call(62, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(controller.wait_children(3, Duration::from_secs(5)));
    let child_cancel = controller.child_ids()[2].clone();
    assert!(controller.cancel(&child_cancel, "stop now"));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    assert_eq!(
        engine.subagent(&child_cancel).unwrap().status,
        agos_tools::SubagentStatus::Cancelled
    );
    assert_eq!(
        engine.job(&call_id(62)).unwrap().status,
        JobStatus::Cancelled
    );
    assert!(!controller.complete(&child_cancel, "late"));
    assert_eq!(
        engine.job(&call_id(62)).unwrap().status,
        JobStatus::Cancelled
    );
    let cancelled_wait = engine
        .wait_child(
            &parent,
            &call_id(63),
            &child_cancel,
            Some(1000),
            Some(host.as_ref()),
            None,
        )
        .unwrap();
    assert_eq!(cancelled_wait.status, WaitStatus::Error);
    assert_eq!(
        cancelled_wait
            .error
            .as_ref()
            .and_then(|e| e.agos_code.as_deref()),
        Some("cancelled")
    );
    let _ = engine.take_emissions();

    // Host-side begin_wait rejection leaves no wait edge and no waiter state.
    let begins_before = host.begin_waits().len();
    let ends_before = host.end_waits().len();
    controller.schedule_block();
    runtime
        .dispatch(
            call(64, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(controller.wait_children(4, Duration::from_secs(5)));
    let child_reject = controller.child_ids()[3].clone();
    host.set_reject_waits(true);
    let rejected = engine
        .wait_child(
            &parent,
            &call_id(65),
            &child_reject,
            Some(1000),
            Some(host.as_ref()),
            None,
        )
        .unwrap_err();
    assert_eq!(rejected.agos_code.as_deref(), Some("wait_rejected"));
    assert!(engine.child_waiters(&child_reject).is_empty());
    assert_eq!(host.begin_waits().len(), begins_before);
    assert_eq!(host.end_waits().len(), ends_before);
    host.set_reject_waits(false);
    assert!(controller.cancel(&child_reject, "cleanup"));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
}

#[test]
fn real_subagent_spawns_child_through_hook_host() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    assert!(register_subagent_tool(&mut runtime));
    let parent = thread_id(70);
    let engine = runtime.engine();
    let running = runtime
        .dispatch(
            call(
                70,
                "subagent",
                object(&[("prompt", JsonValue::String("work".to_owned()))]),
            ),
            &task(&parent),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert_eq!(result_status(&running), Some("running"));
    let spawned = host.spawned_tasks();
    assert_eq!(spawned.len(), 1);
    assert!(
        spawned[0].source_thread_id.is_none(),
        "subagent must be a Fresh independent task, not ForkFrom"
    );
    let child = spawned[0].child_thread_id.clone();
    let job = engine.job(&call_id(70)).unwrap();
    assert_eq!(job.child_thread_id.as_ref(), Some(&child));
    assert!(host.blocking_spawns() > 0); // HookHost spawn placed the worker.
    assert!(complete_subagent_for_kernel(
        &engine,
        &child,
        SubagentOutcome::Completed {
            output: "real result".to_owned(),
            result: Some(JsonValue::String("real".to_owned())),
        },
    ));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let finished = engine.job(&call_id(70)).unwrap();
    assert_eq!(finished.status, JobStatus::Completed);
    assert_eq!(finished.output.as_deref(), Some("real result"));
    let emissions = engine.take_emissions();
    assert_eq!(notification_items(&emissions).len(), 1);
    assert_eq!(notification_items(&emissions)[0].0, parent);

    // Spawn rejection surfaces a stable error and creates no Job.
    let closing_host = FakeHost::new();
    closing_host.set_closing(true);
    let closing_env = host_env(&closing_host);
    let failed = runtime
        .dispatch(
            call(71, "subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &closing_env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(failed.agos_code.as_deref(), Some("subagent_spawn_failed"));
    assert!(engine.job(&call_id(71)).is_none());
}

#[test]
fn waitability_change_does_not_migrate_or_cancel_existing_job_and_no_notice() {
    // INV-DOM-4: changing a registered tool's waitability affects only
    // subsequent requests; existing Jobs stay waitable and no unavailable
    // notice is emitted because the name remains registered.
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    register_wait_tool(&mut runtime);
    let owner = thread_id(80);
    let engine = runtime.engine();
    shell.schedule_block();
    runtime
        .dispatch(
            call(80, "fake_shell", shell_input("existing", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let name = ToolName::new("fake_shell");
    assert!(runtime.update_waitability(&name, Waitability::NonWaitable));
    let specs = runtime.specs(&task(&owner));
    let shell_spec = specs.iter().find(|spec| spec.name == name).unwrap();
    assert_eq!(shell_spec.waitability, Waitability::NonWaitable);
    assert_eq!(engine.job(&call_id(80)).unwrap().status, JobStatus::Running);
    let new_request = runtime
        .dispatch(
            call(81, "fake_shell", shell_input("new", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(new_request.agos_code.as_deref(), Some("not_backgroundable"));
    assert!(runtime.background_thread(&owner).backgrounded.is_empty());
    assert!(shell.release_next(Some("finished".to_owned())));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let waited = engine
        .wait_job(&owner, &call_id(82), &call_id(80), Some(1000), None)
        .unwrap();
    assert_eq!(waited.status, WaitStatus::Ok);
    assert!(waited.execution.unwrap().content.contains("finished"));

    let history = LogicalHistory::from_segment(Arc::new(HistorySegment::new(
        SegmentId::parse("seg_018f0000-0000-7000-8000-000000000080").unwrap(),
        owner.clone(),
        None,
        vec![EventEnvelope::for_thread(
            bot_id(),
            owner.clone(),
            Timestamp::from_unix_millis(1),
            EventPayload::MessageAppended(Message::new(
                MessageId::parse("msg_018f0000-0000-7000-8000-000000000080").unwrap(),
                owner.clone(),
                MessageSource::Model,
                vec![ContentBlock::tool_call(
                    call_id(80),
                    "fake_shell",
                    JsonValue::Null,
                    Provenance::Model {
                        driver: "mock".to_owned(),
                        model: "mock".to_owned(),
                    },
                )],
                false,
                "m",
                Timestamp::from_unix_millis(1),
            )),
        )],
        Vec::new(),
    )));
    let ctx = WakeCtx {
        bot_id: bot_id(),
        thread_id: owner.clone(),
        root: agos_domain::RootTurnKey {
            thread_id: owner.clone(),
            trigger_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000080")
                .unwrap(),
        },
        trigger_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000080").unwrap(),
        task_tag: None,
        task_context: task(&owner),
        history,
        delivered_message_ids: Vec::new(),
        cursors: std::collections::BTreeMap::new(),
    };
    assert!(
        runtime
            .special_proposals(&ctx, SpecialBoundary::FirstModelRequest)
            .is_empty()
    );
}

#[test]
fn wait_child_timeout_does_not_cancel_consume_or_leak_edge() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let controller = register_fake_subagent(&mut runtime);
    register_wait_tool(&mut runtime);
    let parent = thread_id(90);
    let engine = runtime.engine();
    controller.schedule_block();
    runtime
        .dispatch(
            call(90, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(controller.wait_children(1, Duration::from_secs(5)));
    let child = controller.child_ids()[0].clone();
    let _ = engine.take_emissions();

    let timeout = runtime
        .dispatch(
            call(
                91,
                "wait",
                object(&[
                    (
                        "child_thread_id",
                        JsonValue::String(child.as_str().to_owned()),
                    ),
                    ("timeout_ms", JsonValue::Integer(20)),
                ]),
            ),
            &task(&parent),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(result_status(&timeout), Some("timeout"));
    assert!(!timeout.is_error);
    assert_eq!(
        engine.subagent(&child).unwrap().status,
        agos_tools::SubagentStatus::Running
    );
    assert_eq!(engine.job(&call_id(90)).unwrap().status, JobStatus::Running);
    assert_eq!(
        engine
            .job(&call_id(90))
            .unwrap()
            .notification_state
            .as_str(),
        "pending"
    );
    assert_eq!(host.begin_waits().len(), 1);
    assert_eq!(host.end_waits().len(), 1);
    assert!(host.active_wait_calls().is_empty());
    assert!(engine.child_waiters(&child).is_empty());
    assert!(engine.take_emissions().is_empty());

    assert!(controller.complete(&child, "after timeout"));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let completed = engine.take_emissions();
    assert_eq!(notification_items(&completed).len(), 1);
    assert_eq!(
        engine
            .job(&call_id(90))
            .unwrap()
            .notification_state
            .as_str(),
        "admitted"
    );
    // Terminal state wins over zero timeout and consumes the pending notification.
    let terminal = runtime
        .dispatch(
            call(
                92,
                "wait",
                object(&[
                    (
                        "child_thread_id",
                        JsonValue::String(child.as_str().to_owned()),
                    ),
                    ("timeout_ms", JsonValue::Integer(0)),
                ]),
            ),
            &task(&parent),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(result_status(&terminal), Some("ok"));
    assert_eq!(
        engine
            .job(&call_id(90))
            .unwrap()
            .notification_state
            .as_str(),
        "consumed_by_wait"
    );
    assert_eq!(notification_items(&engine.take_emissions()).len(), 0);
}

#[test]
fn fork_and_other_threads_do_not_inherit_source_job_notifications_or_waits() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let controller = register_fake_subagent(&mut runtime);
    register_wait_tool(&mut runtime);
    let source = thread_id(100);
    let fork = thread_id(101);
    let engine = runtime.engine();
    controller.schedule_block();
    runtime
        .dispatch(
            call(100, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&source),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(controller.wait_children(1, Duration::from_secs(5)));
    let child = controller.child_ids()[0].clone();
    let _ = engine.take_emissions();
    assert!(controller.complete(&child, "source only"));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let completed = engine.take_emissions();
    let notifications = notification_items(&completed);
    assert_eq!(notifications.len(), 1);
    assert_eq!(notifications[0].0, source);
    assert!(engine.notifications_for_thread(&fork).is_empty());
    assert!(engine.jobs_for_thread(&fork).is_empty());

    let fork_wait = runtime
        .dispatch(
            call(
                101,
                "wait",
                object(&[(
                    "child_thread_id",
                    JsonValue::String(child.as_str().to_owned()),
                )]),
            ),
            &task(&fork),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(fork_wait.agos_code.as_deref(), Some("wait_rejected"));
    assert!(host.begin_waits().is_empty());
    let fork_job_wait = runtime
        .dispatch(
            call(
                102,
                "wait",
                object(&[(
                    "job_id",
                    JsonValue::String(call_id(100).as_str().to_owned()),
                )]),
            ),
            &task(&fork),
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(fork_job_wait.agos_code.as_deref(), Some("wait_rejected"));
}

#[test]
fn inv_pers_8_subagent_cascade_cancels_unfinished_child_once() {
    // INV-PERS-8: recovery/thread-closure cancellation converges live Jobs and
    // subagent children to cancelled without rerun or duplicate notifications.
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let controller = register_fake_subagent(&mut runtime);
    let parent = thread_id(110);
    let engine = runtime.engine();
    controller.schedule_block();
    runtime
        .dispatch(
            call(110, "fake_subagent", JsonValue::Object(BTreeMap::new())),
            &task(&parent),
            &env,
            DispatchOptions::background(),
        )
        .unwrap();
    assert!(controller.wait_children(1, Duration::from_secs(5)));
    let child = controller.child_ids()[0].clone();
    let _ = engine.take_emissions();
    assert_eq!(
        engine.cancel_thread_jobs(&parent, "cancelled by recovery", false),
        vec![call_id(110)]
    );
    assert!(
        engine
            .cancel_thread_jobs(&parent, "cancelled by recovery", false)
            .is_empty()
    );
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    assert_eq!(
        engine.subagent(&child).unwrap().status,
        agos_tools::SubagentStatus::Cancelled
    );
    assert_eq!(
        engine.job(&call_id(110)).unwrap().status,
        JobStatus::Cancelled
    );
    assert!(!controller.complete(&child, "late result"));
    let emissions = engine.take_emissions();
    assert_eq!(notification_items(&emissions).len(), 1);
    assert!(!notification_items(&emissions)[0].1.wake);
    assert_eq!(notification_items(&emissions)[0].0, parent);
    let waited = engine
        .wait_child(
            &parent,
            &call_id(111),
            &child,
            Some(1000),
            Some(host.as_ref()),
            None,
        )
        .unwrap();
    assert_eq!(waited.status, WaitStatus::Error);
    assert_eq!(
        waited.error.as_ref().and_then(|e| e.agos_code.as_deref()),
        Some("cancelled")
    );
    assert_eq!(
        engine.job(&call_id(110)).unwrap().status,
        JobStatus::Cancelled
    );
}

#[test]
fn extension_runtime_reports_work_counts_busy_idle_and_shutdown() {
    use agos_thread::ExtensionRuntime;
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    let owner = thread_id(120);
    shell.schedule_block();
    runtime
        .dispatch(
            call(120, "fake_shell", shell_input("busy", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    assert_eq!(runtime.name(), "tools");
    let counts = runtime.work_counts();
    assert_eq!(counts.running_jobs, 1);
    assert_eq!(counts.backgrounded_jobs, 1);
    assert!(runtime.busy_snapshot().active >= 1);
    assert!(matches!(
        runtime.wait_idle(Duration::from_millis(10)),
        agos_thread::IdleStatus::Timeout
    ));
    assert!(shell.release_next(Some("done".to_owned())));
    assert!(matches!(
        runtime.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    assert_eq!(runtime.work_counts().running_jobs, 0);
    runtime
        .converge_closed_threads(std::slice::from_ref(&owner))
        .unwrap();
    runtime.bot_deleted(&bot_id()).unwrap();
    runtime.shutdown().unwrap();
    assert!(matches!(
        runtime.wait_idle(Duration::from_secs(1)),
        agos_thread::IdleStatus::ShuttingDown
    ));
}

#[test]
fn wait_after_delivered_notification_returns_result_without_wait_consumed() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    let owner = thread_id(130);
    let engine = runtime.engine();
    shell.schedule_block();
    runtime
        .dispatch(
            call(130, "fake_shell", shell_input("deliver first", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    assert!(shell.release_next(Some("delivered-out".to_owned())));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let emissions = engine.take_emissions();
    assert_eq!(notification_items(&emissions).len(), 1);
    let notification_id = engine.job(&call_id(130)).unwrap().notification_id.unwrap();
    assert!(engine.mark_notification_delivered(&notification_id));
    assert_eq!(
        engine
            .job(&call_id(130))
            .unwrap()
            .notification_state
            .as_str(),
        "delivered"
    );

    let waited = engine
        .wait_job(&owner, &call_id(131), &call_id(130), Some(1000), None)
        .unwrap();
    assert_eq!(waited.status, WaitStatus::Ok);
    assert_eq!(waited.execution.as_ref().unwrap().content, "delivered-out");
    // Delivered notifications are not consumed or cancelled by a later wait.
    assert!(engine.take_emissions().is_empty());
    assert_eq!(
        engine
            .job(&call_id(130))
            .unwrap()
            .notification_state
            .as_str(),
        "delivered"
    );
    assert_eq!(
        engine
            .notification(&notification_id)
            .unwrap()
            .state
            .as_str(),
        "delivered"
    );
    let again = engine
        .wait_job(&owner, &call_id(132), &call_id(130), Some(0), None)
        .unwrap();
    assert_eq!(again.status, WaitStatus::Ok);
    assert!(engine.take_emissions().is_empty());
}

#[test]
fn bounded_retention_long_running_fake_shell_jobs_stay_bounded() {
    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    let owner = thread_id(140);
    runtime.set_retention(RetentionPolicy::new(4, 4, 4));
    let engine = runtime.engine();
    for n in 1..=40u128 {
        shell.schedule_complete(Some(format!("out-{n}")));
        runtime
            .dispatch(
                call(n, "fake_shell", shell_input("work", true)),
                &task(&owner),
                &env,
                DispatchOptions::default(),
            )
            .unwrap();
        assert!(matches!(
            engine.wait_idle(Duration::from_secs(5)),
            agos_thread::IdleStatus::Idle
        ));
        let notification_id = engine
            .job(&call_id(n))
            .expect("job retained until delivered")
            .notification_id
            .unwrap();
        assert!(engine.mark_notification_delivered(&notification_id));
        let (jobs, notifications, subagents) = engine.retained_counts();
        assert!(jobs <= 4, "jobs {jobs} exceeded retention bound");
        assert!(
            notifications <= 4,
            "notifications {notifications} exceeded retention bound"
        );
        assert!(subagents <= 4);
    }
    assert!(engine.job(&call_id(1)).is_none());
    assert_eq!(
        engine.job(&call_id(40)).unwrap().status,
        JobStatus::Completed
    );
    let _ = engine.take_emissions();

    // Unresolved notifications are must-retain even beyond the capacity bound.
    for n in 100..106u128 {
        shell.schedule_complete(Some(format!("pending-{n}")));
        runtime
            .dispatch(
                call(n, "fake_shell", shell_input("pending", true)),
                &task(&owner),
                &env,
                DispatchOptions::default(),
            )
            .unwrap();
        assert!(matches!(
            engine.wait_idle(Duration::from_secs(5)),
            agos_thread::IdleStatus::Idle
        ));
    }
    let (jobs, notifications, _) = engine.retained_counts();
    assert_eq!(jobs, 6);
    assert_eq!(notifications, 6);
    for n in 100..106u128 {
        let notification_id = engine.job(&call_id(n)).unwrap().notification_id.unwrap();
        assert!(engine.mark_notification_delivered(&notification_id));
    }
    let (jobs, notifications, _) = engine.retained_counts();
    assert!(jobs <= 4);
    assert!(notifications <= 4);
}

#[test]
fn inv_thr_10_job_subagent_notification_and_prompt_sanitize_markers() {
    // INV-THR-10 / INV-MOD-6: tool outputs and subagent prompts containing
    // outer markers are escaped instead of panicking or rejecting spawn; each
    // rendered notification/prompt contains its own marker exactly once.
    use agos_domain::{SUBAGENT_PROMPT_MARKER, SpecialPayload, SubagentNotificationState};

    let host = FakeHost::new();
    let env = host_env(&host);
    let mut runtime = ToolRuntime::new();
    let shell = register_fake_shell(&mut runtime);
    assert!(register_subagent_tool(&mut runtime));
    let owner = thread_id(200);
    let engine = runtime.engine();

    // Background job output carries the JobNotification marker.
    shell.schedule_block();
    runtime
        .dispatch(
            call(200, "fake_shell", shell_input("echo marker", true)),
            &task(&owner),
            &env,
            DispatchOptions::default(),
        )
        .expect("background shell");
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let _ = engine.take_emissions();
    assert!(shell.release_next(Some(
        "<agos_job_notification> out <agos_error_context>".to_owned()
    )));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let emissions = engine.take_emissions();
    let notifications = notification_items(&emissions);
    assert_eq!(notifications.len(), 1);
    let [ContentBlock::Special(special)] = notifications[0].1.content.as_slice() else {
        panic!("expected single JobNotification block");
    };
    let SpecialPayload::JobNotification(payload) = &special.payload else {
        panic!("expected JobNotification");
    };
    let output = payload.output.as_deref().expect("job output");
    assert!(!output.contains("<agos_job_notification>"));
    assert!(output.contains("&lt;agos_job_notification&gt;"));
    let rendered = agos_model::render_special(special).expect("render job notification");
    assert_eq!(rendered.matches("<agos_job_notification>").count(), 1);

    // Subagent prompt carries the SubagentPrompt marker; spawn must not fail.
    let prompt = format!("{SUBAGENT_PROMPT_MARKER} do work");
    let child_call = call(
        201,
        "subagent",
        object(&[("prompt", JsonValue::String(prompt))]),
    );
    let dispatch = runtime
        .dispatch(
            child_call,
            &task(&owner),
            &env,
            DispatchOptions::background(),
        )
        .expect("marker prompt must not reject subagent spawn");
    assert_eq!(result_status(&dispatch), Some("running"));
    let wake_items = host.wake_items();
    let prompt_item = wake_items.last().expect("subagent prompt wake item");
    let [ContentBlock::Special(special)] = prompt_item.content.as_slice() else {
        panic!("expected single SubagentPrompt block");
    };
    let SpecialPayload::SubagentPrompt(payload) = &special.payload else {
        panic!("expected SubagentPrompt");
    };
    assert!(!payload.prompt.contains("<agos_subagent_prompt>"));
    assert!(payload.prompt.contains("&lt;agos_subagent_prompt&gt;"));
    let rendered = agos_model::render_special(special).expect("render subagent prompt");
    assert_eq!(rendered.matches("<agos_subagent_prompt>").count(), 1);
    let spawned = host.spawned_tasks();
    let child = spawned
        .last()
        .expect("spawned child")
        .child_thread_id
        .clone();
    assert!(complete_subagent_for_kernel(
        &engine,
        &child,
        SubagentOutcome::Completed {
            output: "<agos_subagent_notification> child result".to_owned(),
            result: None,
        },
    ));
    assert!(matches!(
        engine.wait_idle(Duration::from_secs(5)),
        agos_thread::IdleStatus::Idle
    ));
    let emissions = engine.take_emissions();
    let notifications = notification_items(&emissions);
    let subagent_item = notifications
        .iter()
        .find(|(thread, item)| {
            *thread == owner
                && item.content.iter().any(|block| {
                    matches!(
                        block,
                        ContentBlock::Special(special)
                            if special.kind == agos_domain::SpecialKind::SubagentNotification
                    )
                })
        })
        .map(|(_, item)| item)
        .expect("subagent notification");
    let [ContentBlock::Special(special)] = subagent_item.content.as_slice() else {
        panic!("expected single SubagentNotification block");
    };
    let SpecialPayload::SubagentNotification(payload) = &special.payload else {
        panic!("expected SubagentNotification");
    };
    assert_eq!(payload.state, SubagentNotificationState::Completed);
    assert!(!payload.body.contains("<agos_subagent_notification>"));
    assert!(payload.body.contains("&lt;agos_subagent_notification&gt;"));
    let rendered = agos_model::render_special(special).expect("render subagent notification");
    assert_eq!(rendered.matches("<agos_subagent_notification>").count(), 1);
}
