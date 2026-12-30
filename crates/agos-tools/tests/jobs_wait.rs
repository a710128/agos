//! fake_gate, fake_shell Job, and computed wait behavior tests.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/persistence.md

mod common;

use agos_domain::events::{EventPayload, JobCompletedStatusPayload};
use agos_domain::{
    JobStatus, JobType, MessageSource, NotificationState, Timestamp, ToolCallId, ToolCallStatus,
};
use agos_scheduler::SchedulerApi;
use agos_thread::{Clock, CloseOperation, HookHost, HookLedgerRow};
use agos_tools::JOB_LEDGER_KIND;
use agos_tools::fake::{FAKE_ECHO, FAKE_GATE, FAKE_SHELL};
use serde_json::json;

use common::{Env, env_with_fake_tools, history_has_text, tool_call_records};

fn latest_tool<'a>(
    records: &'a [agos_thread::ToolCallRecord],
    name: &str,
) -> &'a agos_thread::ToolCallRecord {
    records
        .iter()
        .rev()
        .find(|record| record.tool_name == name)
        .unwrap_or_else(|| panic!("missing tool call {name}"))
}

#[test]
fn inv_tool_1_fake_gate_blocks_concurrently_in_a_step_and_cancels() {
    // INV-TOOL-1, INV-THREAD-10: non-waitable tools execute concurrently within
    // one Step; gate failure is a tool error and interrupt cancels a blocked gate.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![
        (FAKE_GATE, json!({"gate_id": "gate-a"})),
        (FAKE_ECHO, json!({"text": "fast"})),
    ]);
    env.driver.push_text("after gate");
    env.send(&env.thread, "run gate");
    env.wait_until("echo completed while gate blocks", || {
        let records = tool_call_records(&env.thread);
        records.iter().any(|record| {
            record.tool_name == FAKE_ECHO && record.status == ToolCallStatus::Completed
        }) && records
            .iter()
            .any(|record| record.tool_name == FAKE_GATE && record.status == ToolCallStatus::Started)
    });
    assert!(
        env.fake
            .as_ref()
            .expect("fake")
            .fail_gate("gate-a", "gate broke")
    );
    env.wait_until("gate failure continuation", || {
        history_has_text(&env.thread, "after gate")
    });
    let records = tool_call_records(&env.thread);
    let gate = latest_tool(&records, FAKE_GATE);
    assert_eq!(gate.status, ToolCallStatus::Completed);
    assert_eq!(
        gate.error.as_ref().expect("gate error").agos_code,
        "tool_error"
    );

    let env = env_with_fake_tools();
    env.driver
        .push_tools(vec![(FAKE_GATE, json!({"gate_id": "gate-b"}))]);
    env.send(&env.thread, "cancel gate");
    env.wait_until("gate started", || {
        tool_call_records(&env.thread)
            .iter()
            .any(|record| record.tool_name == FAKE_GATE && record.status == ToolCallStatus::Started)
    });
    env.thread.interrupt().expect("interrupt");
    env.wait_until_no_pump("gate cancelled", || {
        tool_call_records(&env.thread).iter().any(|record| {
            record.tool_name == FAKE_GATE
                && record.status == ToolCallStatus::Failed
                && record
                    .error
                    .as_ref()
                    .is_some_and(|error| error.agos_code == "cancelled")
        })
    });
    env.wait_for_event("gate cancelled event", |event| {
        matches!(
            event.payload,
            EventPayload::ToolCallFailed(ref payload)
                if payload.error.agos_code == "cancelled"
        )
    });
}

#[test]
fn inv_tool_1_fake_shell_foreground_success_and_execution_timeout() {
    // INV-TOOL-1, INV-PERSIST-1/4: fake_shell foreground success and execution
    // timeout both return a successful tool result (timeout=true) and continue.
    let env = env_with_fake_tools();
    env.driver
        .push_tools(vec![(FAKE_SHELL, json!({"command": "echo hi"}))]);
    env.driver.push_text("shell done");
    env.send(&env.thread, "run shell");
    env.wait_until("shell done", || history_has_text(&env.thread, "shell done"));
    let records = tool_call_records(&env.thread);
    let shell = latest_tool(&records, FAKE_SHELL);
    assert_eq!(shell.status, ToolCallStatus::Completed);
    let result = shell.result.as_ref().expect("shell result");
    assert_eq!(result["status"], json!("completed"));
    assert_eq!(result["output"], json!("hi"));
    assert_eq!(result["exit"], json!(0));
    assert_eq!(result["truncated"], json!(false));

    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": "block", "timeout": 100}),
    )]);
    env.driver.push_text("after timeout");
    env.send(&env.thread, "timeout shell");
    env.wait_until("job started event", || {
        env.collector
            .events()
            .iter()
            .any(|event| matches!(event.payload, EventPayload::JobStarted(_)))
    });
    env.wait_until("shell timeout timer scheduled", || {
        env.host.timer_count() > 0
    });
    let clock = env.clock.now().as_unix_millis();
    env.host.advance_time(clock + 100);
    env.wait_until("timeout continuation", || {
        history_has_text(&env.thread, "after timeout")
    });
    let records = tool_call_records(&env.thread);
    let shell = latest_tool(&records, FAKE_SHELL);
    assert_eq!(shell.status, ToolCallStatus::Completed);
    let result = shell.result.as_ref().expect("timeout result");
    assert_eq!(result["timeout"], json!(true));
    let output = result["output"].as_str().expect("output");
    assert!(output.contains("Timed out before completion"));
    assert!(output.contains("Command exceeded timeout of 100 ms."));
}

#[test]
fn inv_tool_1_fake_shell_background_and_thread_background_conversion() {
    // INV-TOOL-1, INV-THREAD-5, INV-SCHED-2: background=true returns running
    // immediately; thread.background converts a foreground shell, removes its
    // wait reference, and later delivers a synthetic completion notification.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": "block", "gate_id": "conv"}),
    )]);
    env.driver.push_text("converted turn");
    env.driver.push_text("notification turn");
    env.send(&env.thread, "start foreground shell");
    env.wait_until("foreground job started", || {
        env.collector
            .events()
            .iter()
            .any(|event| matches!(event.payload, EventPayload::JobStarted(_)))
    });
    let converted = env.thread.background().expect("background conversion");
    assert_eq!(converted.backgrounded_tool_call_ids.len(), 1);
    env.wait_until("backgrounded continuation", || {
        history_has_text(&env.thread, "converted turn")
    });
    let records = tool_call_records(&env.thread);
    let shell = latest_tool(&records, FAKE_SHELL);
    assert_eq!(shell.status, ToolCallStatus::Completed);
    let result = shell.result.as_ref().expect("running result");
    assert_eq!(result["status"], json!("running"));
    assert!(
        result["output"]
            .as_str()
            .expect("output")
            .contains("Command moved to the background")
    );
    env.wait_for_event("job backgrounded event", |event| {
        matches!(event.payload, EventPayload::JobBackgrounded(_))
    });
    env.wait_for_event("background reminder event", |event| {
        matches!(event.payload, EventPayload::InboxEnqueued(ref p) if p.item.metadata.is_some())
    });
    assert!(env.fake.as_ref().expect("fake").release_job("conv"));
    env.wait_until("synthetic completion notification", || {
        env.thread
            .history()
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content().is_some_and(|t| t.contains("<shell")))
            })
    });
    env.wait_for_event("job completed event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Completed
        )
    });

    // background=true returns running immediately and registers a notification.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": "echo bg", "background": true}),
    )]);
    env.driver.push_text("bg accepted");
    env.send(&env.thread, "background shell");
    env.wait_until("bg accepted", || {
        history_has_text(&env.thread, "bg accepted")
    });
    let records = tool_call_records(&env.thread);
    let shell = latest_tool(&records, FAKE_SHELL);
    assert_eq!(shell.status, ToolCallStatus::Completed);
    assert_eq!(
        shell.result.as_ref().expect("result")["status"],
        json!("running")
    );
    env.wait_until("bg job finished notification", || {
        env.collector.events().iter().any(|event| {
            matches!(
                event.payload,
                EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Completed
            )
        })
    });
}

fn background_shell_job(env: &Env, command: &str) -> ToolCallId {
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": command, "background": true}),
    )]);
    env.driver.push_text("job accepted");
    env.send(&env.thread, "start bg job");
    env.wait_until("bg job accepted", || {
        history_has_text(&env.thread, "job accepted")
    });
    tool_call_records(&env.thread)
        .iter()
        .rev()
        .find(|record| record.tool_name == FAKE_SHELL)
        .expect("shell call")
        .call_id
        .clone()
}

#[test]
fn inv_tool_1_wait_success_error_and_notification_suppression() {
    // INV-TOOL-1, INV-PERSIST-2/4: wait returns structured results for terminal
    // background jobs, and suppresses duplicate completion notifications.
    let env = env_with_fake_tools();
    let job_id = background_shell_job(&env, "block");
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.driver.push_text("wait handled");
    env.send(&env.thread, "wait for job");
    env.wait_until("wait started", || {
        tool_call_records(&env.thread)
            .iter()
            .any(|record| record.tool_name == "wait" && record.status == ToolCallStatus::Started)
    });
    assert!(
        env.fake
            .as_ref()
            .expect("fake")
            .release_job(job_id.as_str())
    );
    env.wait_until("wait handled", || {
        history_has_text(&env.thread, "wait handled")
    });
    let records = tool_call_records(&env.thread);
    let wait_call = latest_tool(&records, agos_tools::wait::WAIT_TOOL_NAME);
    assert_eq!(wait_call.status, ToolCallStatus::Completed);
    assert!(wait_call.error.is_none());
    let result = wait_call.result.as_ref().expect("wait result");
    assert_eq!(result["status"], json!("completed"));
    assert_eq!(result["output"], json!("block completed"));
    env.wait_for_event("wait suppressed notification event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p)
                if p.status == JobCompletedStatusPayload::Completed
                    && p.notification_suppressed_by_wait == Some(true)
        )
    });
    assert!(
        !env.thread
            .history()
            .expect("history")
            .iter()
            .any(|message| message.content().iter().any(|block| {
                block
                    .text_content()
                    .is_some_and(|text| text.contains("<shell") && text.contains("block completed"))
            }))
    );

    // Target job error becomes a tool-level error result (completed(status=error)).
    let env = env_with_fake_tools();
    let job_id = background_shell_job(&env, "fail");
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.driver.push_text("wait error handled");
    env.send(&env.thread, "wait for failing job");
    env.wait_until("wait error handled", || {
        history_has_text(&env.thread, "wait error handled")
    });
    let records = tool_call_records(&env.thread);
    let wait_call = latest_tool(&records, agos_tools::wait::WAIT_TOOL_NAME);
    assert_eq!(wait_call.status, ToolCallStatus::Completed);
    let error = wait_call.error.as_ref().expect("wait error");
    assert_eq!(error.agos_code, "shell_failed");
}

#[test]
fn inv_tool_1_wait_timeout_keeps_job_running_and_late_result_notifies() {
    // INV-TOOL-1, INV-SCHED-2: wait timeout is a successful tool result with
    // timed_out=true, does not cancel the job, and later completion notifies.
    let env = env_with_fake_tools();
    let job_id = background_shell_job(&env, "block");
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string(), "timeout_ms": 100}),
    )]);
    env.driver.push_text("after wait timeout");
    env.send(&env.thread, "wait with timeout");
    env.wait_until("wait started", || {
        tool_call_records(&env.thread)
            .iter()
            .any(|record| record.tool_name == "wait" && record.status == ToolCallStatus::Started)
    });
    env.wait_until("wait timeout timer scheduled", || {
        env.host.timer_count() > 0
    });
    let clock = env.clock.now().as_unix_millis();
    env.host.advance_time(clock + 100);
    env.wait_until("wait timeout result", || {
        history_has_text(&env.thread, "after wait timeout")
    });
    let records = tool_call_records(&env.thread);
    let wait_call = latest_tool(&records, agos_tools::wait::WAIT_TOOL_NAME);
    let result = wait_call.result.as_ref().expect("timeout result");
    assert_eq!(result["timed_out"], json!(true));
    assert_eq!(result["status"], json!("running"));
    assert_eq!(result["metadata"]["status"], json!("running"));
    assert_eq!(env.runtime.job_counts().0, 1);
    assert!(
        env.fake
            .as_ref()
            .expect("fake")
            .release_job(job_id.as_str())
    );
    env.wait_until("late completion notification", || {
        env.thread
            .history()
            .expect("history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    block.text_content().is_some_and(|text| {
                        text.contains("<shell") && text.contains("state=\"completed\"")
                    })
                })
            })
    });
}

#[test]
fn inv_tool_1_wait_rejects_invalid_ownership_foreground_and_terminated_child() {
    // INV-TOOL-1, INV-THREAD-5: unknown/cross-thread/foreground jobs, invalid
    // timeout values, and terminated child threads return tool errors without
    // creating wait edges.
    let env = env_with_fake_tools();
    let unknown = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call");
    env.driver.push_tools(vec![
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": unknown.to_string()}),
        ),
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": unknown.to_string(), "timeout_ms": 0}),
        ),
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": unknown.to_string(), "background": true}),
        ),
    ]);
    env.driver.push_text("bad waits handled");
    env.send(&env.thread, "bad waits");
    env.wait_until("bad waits handled", || {
        history_has_text(&env.thread, "bad waits handled")
    });
    let records = tool_call_records(&env.thread);
    let waits: Vec<_> = records
        .iter()
        .filter(|record| record.tool_name == "wait")
        .collect();
    assert_eq!(waits.len(), 3);
    for wait in &waits {
        assert_eq!(wait.status, ToolCallStatus::Completed);
        assert!(wait.error.is_some());
        let call_id = wait.call_id.to_string();
        env.wait_for_event("wait completion event", |event| {
            matches!(
                event.payload,
                EventPayload::ToolCallCompleted(ref payload) if payload.call_id == call_id
            )
        });
        let duration_ms = env
            .collector
            .events()
            .into_iter()
            .find_map(|event| match event.payload {
                EventPayload::ToolCallCompleted(payload)
                    if payload.call_id == wait.call_id.to_string() =>
                {
                    Some(payload.duration_ms)
                }
                _ => None,
            })
            .expect("wait completion event");
        assert_eq!(
            duration_ms, 0,
            "wait error duration must be elapsed time, not a timestamp"
        );
    }
    assert_eq!(env.scheduler.wait_edge_count(), 0);

    // A wait on a foreground shell job is rejected as unavailable even after
    // the foreground job reaches a terminal state (background flag is false).
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": "block", "gate_id": "fg-wait"}),
    )]);
    env.driver.push_text("front shell done");
    env.send(&env.thread, "front shell");
    env.wait_until("foreground job started", || {
        env.collector
            .events()
            .iter()
            .any(|event| matches!(event.payload, EventPayload::JobStarted(_)))
    });
    let job_id = tool_call_records(&env.thread)
        .iter()
        .rev()
        .find(|record| record.tool_name == FAKE_SHELL)
        .expect("shell")
        .call_id
        .clone();
    assert!(env.fake.as_ref().expect("fake").release_job("fg-wait"));
    env.wait_until("foreground shell done", || {
        history_has_text(&env.thread, "front shell done")
    });
    assert_eq!(env.runtime.job_counts().0, 0);
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.driver.push_text("foreground wait handled");
    env.send(&env.thread, "wait foreground job");
    env.wait_until("foreground wait handled", || {
        history_has_text(&env.thread, "foreground wait handled")
    });
    let records = tool_call_records(&env.thread);
    let foreground_wait = latest_tool(&records, agos_tools::wait::WAIT_TOOL_NAME);
    assert_eq!(foreground_wait.status, ToolCallStatus::Completed);
    assert_eq!(
        foreground_wait
            .error
            .as_ref()
            .expect("foreground wait error")
            .agos_code,
        "wait_unavailable"
    );
    assert_eq!(env.scheduler.wait_edge_count(), 0);

    // Terminated child job target returns the generic wait_unavailable error.
    let env = env_with_fake_tools();
    let child = env
        .host
        .create_child_thread(env.thread.id(), Some("child".to_owned()), None)
        .expect("child");
    let child_id = child.id().clone();
    child
        .close(
            CloseOperation::Terminate,
            agos_domain::events::TombstoneCausePayload {
                kind: agos_domain::events::TombstoneCauseKindPayload::ThreadTerminate,
                root_thread_id: Some(child_id.to_string()),
                bot_id: None,
            },
            None,
        )
        .expect("terminate child");
    let job_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("call");
    let ledger = HookLedgerRow {
        kind: JOB_LEDGER_KIND.to_owned(),
        payload: json!({
            "job_id": job_id.to_string(),
            "bot_id": env.bot_id.to_string(),
            "thread_id": env.thread.id().to_string(),
            "call_id": job_id.to_string(),
            "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
            "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            "job_started_seq": 1,
            "tool_name": "fake_subagent",
            "job_type": "subagent",
            "description": "child",
            "input_json": "{}",
            "child_thread_id": child_id.to_string(),
            "status": "running",
            "background": true,
            "notification_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
            "notification_state": "pending",
            "result_json": null,
            "output_json": null,
            "error_json": null,
            "timeout": null,
            "started_at": 1_700_000_000_000u64,
            "completed_at": null,
        }),
    };
    env.host.set_ledger(env.thread.id(), vec![ledger]);
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.driver.push_text("terminated wait handled");
    env.send(&env.thread, "wait terminated child");
    env.wait_until("terminated wait handled", || {
        history_has_text(&env.thread, "terminated wait handled")
    });
    let records = tool_call_records(&env.thread);
    let wait_call = latest_tool(&records, agos_tools::wait::WAIT_TOOL_NAME);
    assert_eq!(wait_call.status, ToolCallStatus::Completed);
    assert_eq!(
        wait_call.error.as_ref().expect("error").agos_code,
        "wait_unavailable"
    );
    assert_eq!(env.scheduler.wait_edge_count(), 0);
}

#[test]
fn inv_tool_1_wait_reads_terminal_job_from_readonly_ledger_port() {
    // INV-TOOL-1: terminal job facts can be read through the injected
    // read-only ledger port even when not present in the in-memory job map.
    let env = env_with_fake_tools();
    let job_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("call");
    let ledger = HookLedgerRow {
        kind: JOB_LEDGER_KIND.to_owned(),
        payload: json!({
            "job_id": job_id.to_string(),
            "bot_id": env.bot_id.to_string(),
            "thread_id": env.thread.id().to_string(),
            "call_id": job_id.to_string(),
            "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
            "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            "job_started_seq": 1,
            "tool_name": "fake_shell",
            "job_type": "shell",
            "description": null,
            "input_json": "{\"command\":\"echo ledger\"}",
            "child_thread_id": null,
            "status": "completed",
            "background": true,
            "notification_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
            "notification_state": "delivered",
            "result_json": "{\"status\":\"completed\",\"output\":\"ledger output\",\"truncated\":false}",
            "output_json": "\"ledger output\"",
            "error_json": null,
            "timeout": null,
            "started_at": 1_700_000_000_000u64,
            "completed_at": 1_700_000_000_100u64,
        }),
    };
    env.host.set_ledger(env.thread.id(), vec![ledger]);
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.driver.push_text("ledger wait handled");
    env.send(&env.thread, "wait ledger job");
    env.wait_until("ledger wait handled", || {
        history_has_text(&env.thread, "ledger wait handled")
    });
    let records = tool_call_records(&env.thread);
    let wait_call = latest_tool(&records, agos_tools::wait::WAIT_TOOL_NAME);
    assert_eq!(wait_call.status, ToolCallStatus::Completed);
    let result = wait_call.result.as_ref().expect("result");
    assert_eq!(result["output"], json!("ledger output"));
}

#[test]
fn inv_thread_5_and_sched_4_concurrent_waits_share_edge_and_record_sorted_wait_call_ids() {
    // INV-THREAD-5, INV-SCHED-4, INV-TOOL-1: concurrent waits on one child job
    // share a single (parent, child) edge, record all wait_call_ids sorted in
    // one job.wait_consumed event, and suppress duplicate notifications.
    let env = env_with_fake_tools();
    let child = env
        .host
        .create_child_thread(env.thread.id(), Some("child".to_owned()), None)
        .expect("child");
    let child_id = child.id().clone();
    let job_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("call");
    env.runtime.restore_jobs(vec![agos_tools::JobLedgerRecord {
        job_id: job_id.clone(),
        bot_id: env.bot_id.clone(),
        thread_id: env.thread.id().clone(),
        call_id: job_id.clone(),
        turn_id: agos_domain::TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
            .expect("turn"),
        reply_message_id: agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
            .expect("msg"),
        job_started_seq: 1,
        tool_name: "fake_subagent".to_owned(),
        job_type: JobType::Subagent,
        description: Some("child".to_owned()),
        input_json: "{}".to_owned(),
        child_thread_id: Some(child_id.clone()),
        status: JobStatus::Running,
        background: true,
        notification_id: Some(
            agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f")
                .expect("notification"),
        ),
        notification_state: NotificationState::Pending,
        result_json: None,
        output_json: None,
        error_json: None,
        timeout: None,
        started_at: Timestamp::from_unix_millis(1_700_000_000_000),
        completed_at: None,
    }]);
    env.driver.push_tools(vec![
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": job_id.to_string()}),
        ),
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": job_id.to_string()}),
        ),
    ]);
    env.send(&env.thread, "wait both");
    env.wait_until("two wait call ids on edge", || {
        env.scheduler
            .wait_call_ids(env.thread.id(), &child_id)
            .is_some_and(|ids| ids.len() == 2)
    });
    let wait_ids = env
        .scheduler
        .wait_call_ids(env.thread.id(), &child_id)
        .expect("edge");
    assert_eq!(wait_ids.len(), 2);
    // Child completes and delivers structured results to both waits in one batch.
    env.driver.push_text("child finished");
    env.driver.push_text("both waits handled");
    child
        .send_message(
            agos_thread::SendInput {
                source: MessageSource::System,
                content: vec![agos_domain::ContentBlock::text(
                    "work",
                    agos_domain::Provenance::System,
                )],
                wake: true,
                delivery: agos_domain::DeliveryMode::Steer,
                dedup_key: None,
            },
            false,
        )
        .expect("prompt child");
    env.wait_until("both waits handled", || {
        history_has_text(&env.thread, "both waits handled")
    });
    let records = tool_call_records(&env.thread);
    let waits: Vec<_> = records
        .iter()
        .filter(|record| record.tool_name == "wait")
        .collect();
    assert_eq!(waits.len(), 2);
    for wait in waits {
        assert_eq!(wait.status, ToolCallStatus::Completed);
        let result = wait.result.as_ref().expect("result");
        assert_eq!(result["thread_id"], json!(child_id.to_string()));
        assert_eq!(result["output"], json!("child finished"));
    }
    assert_eq!(wait_ids.len(), 2);
    assert!(
        env.scheduler
            .wait_call_ids(env.thread.id(), &child_id)
            .is_none()
    );
    assert_eq!(env.scheduler.wait_edge_count(), 0);
    env.wait_for_event("suppressed notification event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p) if p.notification_suppressed_by_wait == Some(true)
        )
    });
}

#[test]
fn inv_tool_1_and_persist_2_concurrent_terminal_waits_record_sorted_wait_call_ids() {
    // INV-TOOL-1, INV-PERSIST-2: multiple waits consuming the same terminal
    // notified job publish one job.wait_consumed with wait_call_ids sorted
    // ascending and return structured results without duplicate notifications.
    let env = env_with_fake_tools();
    let job_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("call");
    let notification_id = agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f")
        .expect("notification");
    env.runtime.restore_jobs(vec![agos_tools::JobLedgerRecord {
        job_id: job_id.clone(),
        bot_id: env.bot_id.clone(),
        thread_id: env.thread.id().clone(),
        call_id: job_id.clone(),
        turn_id: agos_domain::TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
            .expect("turn"),
        reply_message_id: agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
            .expect("msg"),
        job_started_seq: 1,
        tool_name: "fake_shell".to_owned(),
        job_type: JobType::Shell,
        description: None,
        input_json: "{}".to_owned(),
        child_thread_id: None,
        status: JobStatus::Completed,
        background: true,
        notification_id: Some(notification_id),
        notification_state: NotificationState::Pending,
        result_json: Some(
            "{\"status\":\"completed\",\"output\":\"terminal output\",\"truncated\":false}"
                .to_owned(),
        ),
        output_json: Some("\"terminal output\"".to_owned()),
        error_json: None,
        timeout: None,
        started_at: Timestamp::from_unix_millis(1_700_000_000_000),
        completed_at: Some(Timestamp::from_unix_millis(1_700_000_000_100)),
    }]);
    env.driver.push_tools(vec![
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": job_id.to_string()}),
        ),
        (
            agos_tools::wait::WAIT_TOOL_NAME,
            json!({"job_id": job_id.to_string()}),
        ),
    ]);
    env.driver.push_text("terminal waits handled");
    env.send(&env.thread, "wait terminal both");
    env.wait_until("terminal waits handled", || {
        history_has_text(&env.thread, "terminal waits handled")
    });
    let records = tool_call_records(&env.thread);
    let waits: Vec<_> = records
        .iter()
        .filter(|record| record.tool_name == "wait")
        .collect();
    assert_eq!(waits.len(), 2);
    for wait in &waits {
        assert_eq!(wait.status, ToolCallStatus::Completed);
        assert_eq!(
            wait.result.as_ref().expect("result")["output"],
            json!("terminal output")
        );
    }
    env.wait_for_event("wait consumed event", |event| {
        matches!(event.payload, EventPayload::JobWaitConsumed(_))
    });
    let consumed: Vec<_> = env
        .collector
        .events()
        .into_iter()
        .filter_map(|event| match event.payload {
            EventPayload::JobWaitConsumed(payload) => Some(payload),
            _ => None,
        })
        .collect();
    assert_eq!(consumed.len(), 1);
    let mut expected: Vec<String> = waits.iter().map(|wait| wait.call_id.to_string()).collect();
    expected.sort();
    assert_eq!(consumed[0].wait_call_ids, expected);
}

#[test]
fn inv_tool_1_and_persist_4_wait_call_cancelled_on_tombstone_without_late_notice() {
    // INV-TOOL-1, INV-PERSIST-4: closing a thread with an active wait call
    // fails the wait with tool.call.failed(cancelled), cancels its underlying
    // Job, emits the is_error result message, and discards late completion.
    let env = env_with_fake_tools();
    let job_id = background_shell_job(&env, "block");
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.send(&env.thread, "wait then tombstone");
    env.wait_until("wait started", || {
        tool_call_records(&env.thread)
            .iter()
            .any(|record| record.tool_name == "wait" && record.status == ToolCallStatus::Started)
    });
    env.thread
        .close(
            CloseOperation::Terminate,
            agos_domain::events::TombstoneCausePayload {
                kind: agos_domain::events::TombstoneCauseKindPayload::ThreadTerminate,
                root_thread_id: Some(env.thread.id().to_string()),
                bot_id: None,
            },
            None,
        )
        .expect("terminate");
    env.wait_until_no_pump("wait cancelled", || {
        tool_call_records(&env.thread).iter().any(|record| {
            record.tool_name == "wait"
                && record.status == ToolCallStatus::Failed
                && record
                    .error
                    .as_ref()
                    .is_some_and(|error| error.agos_code == "cancelled")
        })
    });
    env.wait_for_event("job cancelled event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Cancelled
        )
    });
    let events = env.collector.events();
    let job_cancelled = events.iter().position(|event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Cancelled
        )
    });
    let job_cancelled = job_cancelled.expect("job cancelled");
    let terminated = events
        .iter()
        .position(|event| matches!(event.payload, EventPayload::ThreadTerminated(_)))
        .expect("terminated");
    assert!(job_cancelled < terminated);
    assert!(
        !events
            .iter()
            .skip(job_cancelled)
            .any(|event| { matches!(event.payload, EventPayload::InboxEnqueued(_)) })
    );
    // Late release after tombstone must not append notifications or events.
    // Wait deterministically for all worker tasks to drain instead of sleeping.
    let before = events.len();
    assert!(
        env.fake
            .as_ref()
            .expect("fake")
            .release_job(job_id.as_str())
    );
    env.wait_until_no_pump("late worker tasks drained", || {
        env.host.in_flight_tasks() == 0
    });
    assert_eq!(env.collector.events().len(), before);
}
