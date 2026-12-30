//! Subagent tool contract tests: foreground/background, continue, fork,
//! lifecycle termination convergence, and restart non-recovery.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/threads.md

mod common;

use std::collections::HashSet;

use agos_domain::events::{
    EventPayload, JobCompletedStatusPayload, TombstoneCauseKindPayload, TombstoneCausePayload,
};
use agos_domain::{
    JobStatus, JobType, NotificationState, ThreadId, ThreadStatus, Timestamp, ToolCallId,
    ToolCallStatus,
};
use agos_scheduler::SchedulerApi;
use agos_thread::{Clock, CloseOperation, HookHost, Thread, ToolCallRecord};
use agos_tools::fake::FAKE_SUBAGENT;
use serde_json::json;

use common::{env_with_fake_tools, history_has_text, tool_call_records};

fn latest_subagent(thread: &std::sync::Arc<Thread>) -> ToolCallRecord {
    tool_call_records(thread)
        .into_iter()
        .rev()
        .find(|record| record.tool_name == FAKE_SUBAGENT)
        .expect("subagent call record")
}

fn find_child(env: &common::Env, parent: &Thread) -> std::sync::Arc<Thread> {
    env.host
        .thread_list()
        .into_iter()
        .find(|thread| thread.id() != parent.id())
        .expect("child thread")
}

#[test]
fn inv_thread_5_and_sched_4_and_tool_1_subagent_foreground_wait_edge_continue_and_terminate() {
    // INV-THREAD-5, INV-SCHED-4, INV-SCHED-2, INV-TOOL-1: foreground subagent
    // forms a unique parent->child wait edge (WaitingChild), completes with
    // child output, can be continued by its parent, and terminating the child
    // converges the parent foreground job without resuming the child.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SUBAGENT,
        json!({"description": "child one", "prompt": "do child work"}),
    )]);
    env.driver.push_tools(vec![(
        agos_tools::fake::FAKE_GATE,
        json!({"gate_id": "child-gate"}),
    )]);
    env.driver.push_text("child reply");
    env.driver.push_text("parent done");
    env.send(&env.thread, "start child");
    env.wait_until("parent waiting child edge", || {
        let child = env
            .host
            .thread_list()
            .into_iter()
            .find(|thread| thread.id() != env.thread.id());
        child.is_some_and(|child| {
            env.scheduler
                .wait_call_ids(env.thread.id(), child.id())
                .is_some_and(|ids| ids.len() == 1)
        })
    });
    let child = find_child(&env, &env.thread);
    let parent_call = latest_subagent(&env.thread);
    assert_eq!(
        env.scheduler.wait_call_ids(env.thread.id(), child.id()),
        Some(vec![parent_call.call_id.to_string()])
    );
    assert_eq!(
        env.scheduler.phase(env.thread.id()),
        Some(agos_scheduler::ThreadPhase::WaitingChild)
    );
    assert!(env.fake.as_ref().expect("fake").release_gate("child-gate"));
    env.wait_until("parent done", || {
        history_has_text(&env.thread, "parent done")
    });
    let record = latest_subagent(&env.thread);
    assert_eq!(record.status, ToolCallStatus::Completed);
    let result = record.result.as_ref().expect("result");
    assert_eq!(result["thread_id"], json!(child.id().to_string()));
    assert_eq!(result["status"], json!("completed"));
    assert_eq!(result["output"], json!("child reply"));
    assert!(history_has_text(&child, "do child work"));
    assert!(history_has_text(&child, "child reply"));
    assert_eq!(env.scheduler.wait_edge_count(), 0);
    env.wait_for_event("subagent completed event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Completed
        )
    });

    // Continue the existing child thread through the parent's subagent tool.
    env.driver.push_tools(vec![(
        FAKE_SUBAGENT,
        json!({
            "description": "child again",
            "prompt": "second task",
            "thread_id": child.id().to_string()
        }),
    )]);
    env.driver.push_text("child second");
    env.driver.push_text("parent second");
    env.send(&env.thread, "continue child");
    env.wait_until("parent second", || {
        history_has_text(&env.thread, "parent second")
    });
    let record = latest_subagent(&env.thread);
    assert_eq!(record.status, ToolCallStatus::Completed);
    assert_eq!(
        record.result.as_ref().expect("result")["output"],
        json!("child second")
    );
    assert!(history_has_text(&child, "second task"));
    assert!(history_has_text(&child, "child second"));

    // A terminated child active in the ledger causes parent wait validation to
    // reject with the generic wait_unavailable error and no wait edge.
    let env = env_with_fake_tools();
    let child = env
        .host
        .create_child_thread(env.thread.id(), Some("term-child".to_owned()), None)
        .expect("child");
    let child_id = child.id().clone();
    child
        .close(
            CloseOperation::Terminate,
            TombstoneCausePayload {
                kind: TombstoneCauseKindPayload::ThreadTerminate,
                root_thread_id: Some(child_id.to_string()),
                bot_id: None,
            },
            None,
        )
        .expect("terminate child");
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
        tool_name: FAKE_SUBAGENT.to_owned(),
        job_type: JobType::Subagent,
        description: Some("term-child".to_owned()),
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
    env.driver.push_tools(vec![(
        agos_tools::wait::WAIT_TOOL_NAME,
        json!({"job_id": job_id.to_string()}),
    )]);
    env.driver.push_text("terminated child wait handled");
    env.send(&env.thread, "wait terminated child");
    env.wait_until("terminated child wait handled", || {
        history_has_text(&env.thread, "terminated child wait handled")
    });
    let wait = tool_call_records(&env.thread)
        .into_iter()
        .rev()
        .find(|record| record.tool_name == "wait")
        .expect("wait");
    assert_eq!(
        wait.error.as_ref().expect("error").agos_code,
        "wait_unavailable"
    );
    assert_eq!(env.scheduler.wait_edge_count(), 0);
}

#[test]
fn inv_tool_1_subagent_fork_mode_copies_parent_prefix() {
    // INV-TOOL-1, INV-THREAD-8: fork=true subagent copies the parent history
    // prefix and appends the child prompt/result after the copied history.
    let env = env_with_fake_tools();
    env.driver.push_text("parent reply");
    env.send(&env.thread, "parent context");
    env.wait_until("parent reply", || {
        history_has_text(&env.thread, "parent reply")
    });
    env.driver.push_tools(vec![(
        FAKE_SUBAGENT,
        json!({
            "description": "forked child",
            "prompt": "fork work",
            "fork": true
        }),
    )]);
    env.driver.push_text("fork child reply");
    env.driver.push_text("parent fork done");
    env.send(&env.thread, "start fork child");
    env.wait_until("parent fork done", || {
        history_has_text(&env.thread, "parent fork done")
    });
    let child = find_child(&env, &env.thread);
    let child_history = child.history().expect("child history");
    assert!(
        child_history.iter().any(|message| message
            .content()
            .iter()
            .any(|block| { block.text_content() == Some("parent context") })),
        "forked child must copy parent history prefix"
    );
    assert!(history_has_text(&child, "parent reply"));
    assert!(history_has_text(&child, "fork work"));
    assert!(history_has_text(&child, "fork child reply"));
    let record = latest_subagent(&env.thread);
    assert_eq!(record.status, ToolCallStatus::Completed);
    assert_eq!(
        record.result.as_ref().expect("result")["output"],
        json!("fork child reply")
    );
}

#[test]
fn inv_tool_1_subagent_background_notification_and_lifecycle_cleanup() {
    // INV-TOOL-1, INV-PERSIST-1: background subagent returns running
    // immediately, notifies the parent with a deterministic <subagent> item,
    // and lifecycle termination emits job.completed(cancelled) with no
    // synthetic completion notification.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SUBAGENT,
        json!({
            "description": "bg child",
            "prompt": "bg work",
            "background": true
        }),
    )]);
    env.driver.push_text("parent continues");
    env.driver.push_text("bg child done");
    env.driver.push_text("parent notified");
    env.send(&env.thread, "start background child");
    env.wait_until("parent continues", || {
        history_has_text(&env.thread, "parent continues")
    });
    let record = latest_subagent(&env.thread);
    assert_eq!(record.status, ToolCallStatus::Completed);
    assert_eq!(
        record.result.as_ref().expect("result")["status"],
        json!("running")
    );
    let child_id = record.result.as_ref().expect("result")["thread_id"]
        .as_str()
        .expect("child thread id")
        .to_owned();
    env.wait_until("subagent synthetic notification", || {
        env.thread
            .history()
            .expect("history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    block.text_content().is_some_and(|text| {
                        text.contains("<subagent") && text.contains("state=\"completed\"")
                    })
                })
            })
    });
    let child = env
        .host
        .thread(&ThreadId::parse(&child_id).expect("child id"))
        .expect("child thread exists");
    assert!(history_has_text(&child, "bg work"));

    // Interrupt/close of a foreground subagent cancels the Job without a
    // synthetic completion notification.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SUBAGENT,
        json!({"description": "blocking child", "prompt": "block"}),
    )]);
    env.driver.push_tools(vec![(
        agos_tools::fake::FAKE_GATE,
        json!({"gate_id": "term-gate"}),
    )]);
    env.send(&env.thread, "start blocking child");
    env.wait_until("child gate started", || {
        let child = env
            .host
            .thread_list()
            .into_iter()
            .find(|thread| thread.id() != env.thread.id());
        child.is_some_and(|child| {
            tool_call_records(&child)
                .iter()
                .any(|record| record.tool_name == agos_tools::fake::FAKE_GATE)
        })
    });
    env.thread.interrupt().expect("interrupt parent");
    env.wait_until_no_pump("foreground subagent cancelled", || {
        tool_call_records(&env.thread).iter().any(|record| {
            record.tool_name == FAKE_SUBAGENT
                && record.status == ToolCallStatus::Failed
                && record
                    .error
                    .as_ref()
                    .is_some_and(|error| error.agos_code == "cancelled")
        })
    });
    env.wait_for_event("subagent cancelled job event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Cancelled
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
                    .is_some_and(|text| text.contains("<subagent"))
            }))
    );

    // Terminating only the child converges the parent's foreground Job via the
    // runtime cross-boundary convergence path.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SUBAGENT,
        json!({"description": "child only term", "prompt": "term"}),
    )]);
    env.driver.push_tools(vec![(
        agos_tools::fake::FAKE_GATE,
        json!({"gate_id": "cross-gate"}),
    )]);
    env.send(&env.thread, "start cross child");
    env.wait_until("child gate started", || {
        let child = env
            .host
            .thread_list()
            .into_iter()
            .find(|thread| thread.id() != env.thread.id());
        child.is_some_and(|child| {
            tool_call_records(&child)
                .iter()
                .any(|record| record.tool_name == agos_tools::fake::FAKE_GATE)
        })
    });
    let child = find_child(&env, &env.thread);
    let child_id = child.id().clone();
    child
        .close(
            CloseOperation::Terminate,
            TombstoneCausePayload {
                kind: TombstoneCauseKindPayload::ThreadTerminate,
                root_thread_id: Some(child_id.to_string()),
                bot_id: None,
            },
            None,
        )
        .expect("terminate child");
    let affected: HashSet<_> = std::iter::once(child_id).collect();
    env.runtime
        .converge_cross_boundary_child_jobs(&env.host, &affected);
    env.wait_until_no_pump("parent job converged", || {
        tool_call_records(&env.thread).iter().any(|record| {
            record.tool_name == FAKE_SUBAGENT && record.status == ToolCallStatus::Failed
        })
    });
    env.wait_for_event("converged parent job event", |event| {
        matches!(
            event.payload,
            EventPayload::JobCompleted(ref p)
                if p.status == JobCompletedStatusPayload::Cancelled
                    && p.notification_suppressed_by_wait.is_none()
        )
    });
}

#[test]
fn inv_persist_4_subagent_restart_cancels_job_without_resuming_child() {
    // INV-PERSIST-4, INV-TOOL-1: restart recovery cancels a running
    // background subagent Job with a wake=false cancelled notification and
    // never restores or resumes the child thread.
    let env = env_with_fake_tools();
    let job_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("call");
    let notification_id = agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f")
        .expect("notification");
    let missing_child =
        agos_domain::ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("child");
    env.runtime.restore_jobs(vec![agos_tools::JobLedgerRecord {
        job_id: job_id.clone(),
        bot_id: env.bot_id.clone(),
        thread_id: env.thread.id().clone(),
        call_id: job_id.clone(),
        turn_id: agos_domain::TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")
            .expect("turn"),
        reply_message_id: agos_domain::MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a6c")
            .expect("msg"),
        job_started_seq: 1,
        tool_name: FAKE_SUBAGENT.to_owned(),
        job_type: JobType::Subagent,
        description: Some("restart child".to_owned()),
        input_json: "{\"description\":\"restart child\",\"prompt\":\"work\"}".to_owned(),
        child_thread_id: Some(missing_child.clone()),
        status: JobStatus::Running,
        background: true,
        notification_id: Some(notification_id.clone()),
        notification_state: NotificationState::Pending,
        result_json: None,
        output_json: None,
        error_json: None,
        timeout: None,
        started_at: Timestamp::from_unix_millis(1_700_000_000_000),
        completed_at: None,
    }]);
    let entity = agos_domain::Thread::from_parts(
        env.thread.id().clone(),
        env.thread.bot_id().clone(),
        Some("restored".to_owned()),
        None,
        128,
        ThreadStatus::Active,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
    let restored = Thread::restore(
        common::restored_input(entity, Vec::new(), Vec::new()),
        env.host.deps(),
    )
    .expect("restore thread");
    env.host.replace_thread(restored.clone());
    let outcome = restored
        .recover(agos_thread::RecoveryInput {
            now: env.clock.now(),
            max_restart_resume_attempts: 10,
        })
        .expect("recover");
    assert!(outcome.events.iter().any(|event| matches!(
        event.payload,
        EventPayload::JobCompleted(ref p) if p.status == JobCompletedStatusPayload::Cancelled
    )));
    let cancelled_notice = outcome
        .events
        .iter()
        .find_map(|event| match &event.payload {
            EventPayload::InboxEnqueued(payload) => Some(&payload.item),
            _ => None,
        })
        .expect("cancelled notification");
    assert!(!cancelled_notice.wake);
    assert_eq!(cancelled_notice.id, notification_id.to_string());
    let text = cancelled_notice
        .content
        .iter()
        .find_map(|block| match block {
            agos_domain::events::ContentBlockPayload::Text { text, .. } => Some(text.clone()),
            _ => None,
        })
        .expect("notification text");
    assert!(text.contains("<subagent"));
    assert!(text.contains("state=\"cancelled\""));
    assert!(text.contains("Subagent cancelled"));
    assert!(env.host.thread(&missing_child).is_none());
    assert_eq!(env.host.thread_list().len(), 1);
}
