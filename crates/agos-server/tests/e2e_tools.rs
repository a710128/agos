#![allow(missing_docs)]
mod common;

use agos_domain::{
    ContentBlock, MessageSource, SpecialKind, SpecialPayload, ToolUnavailableStatus,
};
use agos_model::{ModelDriver, ToolDefinition};
use agos_protocol::ThreadGetParams;
use agos_tools::fakes::{FakeGate, FakeShell, FakeSubagent, register_fake_echo};
use agos_tools::{SubagentStatus, ToolNotificationState};
use common::*;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn inv_ker_4_tool_schema_is_real_json_schema_and_filtered_by_policy() {
    let recording = RecordingMock::new(vec![response_text(&["done"])]);
    let ts = TestServer::start_with(recording.clone() as Arc<dyn ModelDriver>, |runtime| {
        assert!(register_fake_echo(runtime));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "hello");
    assert!(wait_thread_text(&ts.client, &thread.thread_id, "done"));
    let inputs = recording.inputs();
    assert_eq!(inputs.len(), 1);
    let tools = inputs[0].tools();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name()).collect();
    assert!(names.contains(&"fake_echo"));
    assert!(names.contains(&"wait"));
    assert!(names.contains(&"subagent"));
    let echo = tools
        .iter()
        .find(|tool| tool.name() == "fake_echo")
        .unwrap();
    let parameters = echo.parameters();
    assert_eq!(parameters["type"], json!("object"));
    assert_eq!(parameters["properties"]["text"]["type"], json!("string"));
    assert_eq!(parameters["required"], json!(["text"]));
    assert_eq!(parameters["additionalProperties"], json!(false));
    assert!(parameters.is_object());
    let _ = std::marker::PhantomData::<ToolDefinition>;
}

#[test]
fn inv_ker_4_tool_loop_fake_echo_and_failure_does_not_crash_thread() {
    let main = mock_driver(vec![
        response_tool_calls(vec![("fake_echo", r#"{"text":"ping"}"#.to_owned())]),
        response_tool_calls(vec![("bad", r#"{}"#.to_owned())]),
        response_text(&["recovered"]),
    ]);
    let ts = TestServer::start_with(main, |runtime| {
        assert!(register_fake_echo(runtime));
        runtime.register(
            agos_thread::ToolSpec::new("bad", agos_domain::JsonValue::Null),
            Arc::new(|_, _| Err(agos_thread::ToolError::new("boom").with_code("boom"))),
        );
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "use tools");
    assert!(wait_thread_text(&ts.client, &thread.thread_id, "recovered"));
    let snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    let results: Vec<(String, bool)> = snapshot
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                content, is_error, ..
            } => Some((content.clone(), *is_error)),
            _ => None,
        })
        .collect();
    assert!(
        results
            .iter()
            .any(|(content, is_error)| content == "ping" && !is_error)
    );
    assert!(
        results
            .iter()
            .any(|(content, is_error)| content == "boom" && *is_error)
    );
    assert!(
        snapshot
            .messages
            .iter()
            .any(|m| matches!(m.source, MessageSource::Tool { .. }))
    );
}

#[test]
fn inv_thr_tool_parallel_gate_runs_same_step_tools_concurrently() {
    let gate = FakeGate::new();
    let main = mock_driver(vec![
        response_tool_calls(vec![
            ("gate", r#"{"text":"a"}"#.to_owned()),
            ("gate", r#"{"text":"b"}"#.to_owned()),
        ]),
        response_text(&["finished"]),
    ]);
    let gate_for_tools = gate.clone();
    let ts = TestServer::start_with(main, move |runtime| {
        assert!(gate_for_tools.register(runtime, "gate"));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "parallel");
    assert!(gate.wait_entered(2, Duration::from_secs(5)));
    assert!(gate.max_concurrent() >= 2);
    gate.release_all();
    assert!(wait_thread_text(&ts.client, &thread.thread_id, "finished"));
}

#[test]
fn inv_thr_4_background_conversion_notification_and_completion() {
    let shell = FakeShell::new();
    shell.schedule_block();
    let shell_for_tools = shell.clone();
    let main = mock_driver(vec![
        response_tool_calls(vec![("fake_shell", r#"{"command":"job"}"#.to_owned())]),
        response_text(&["running-ack"]),
        response_text(&["notified"]),
    ]);
    let ts = TestServer::start_with(main, move |runtime| {
        assert!(shell_for_tools.register(runtime, "fake_shell"));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "start job");
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    let backgrounded = ts
        .client
        .thread_background(&thread.thread_id, Some(TIMEOUT))
        .unwrap();
    assert_eq!(backgrounded.backgrounded.len(), 1);
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "running-ack"
    ));
    assert!(shell.release_next(Some("job-output".to_owned())));
    assert!(wait_thread_text(&ts.client, &thread.thread_id, "notified"));
    let snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(snapshot.messages.iter().any(|message| {
        message.item_type == Some(agos_domain::ItemType::Synthetic)
            && message.content.iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::JobNotification
                            && matches!(
                                &special.payload,
                                SpecialPayload::JobNotification(payload)
                                    if payload.notice == "job_completed"
                                        && payload.output.as_deref() == Some("job-output")
                            )
                )
            })
    }));
    // Storage projection accepted job events and synthetic inbox events.
    ts.server.kernel().flush_storage().unwrap();
    let counts = ts.server.kernel().storage_counts().unwrap();
    assert!(counts.background_jobs >= 1);
    let metrics = ts.client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.jobs.running, 0);
}

#[test]
fn e2e_interrupt_cancels_foreground_fake_shell_job() {
    let shell = FakeShell::new();
    shell.schedule_block();
    let shell_for_tools = shell.clone();
    let main = mock_driver(vec![
        response_tool_calls(vec![("fake_shell", r#"{"command":"blocked"}"#.to_owned())]),
        response_text(&["after-interrupt"]),
    ]);
    let ts = TestServer::start_with(main, move |runtime| {
        assert!(shell_for_tools.register(runtime, "fake_shell"));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "start blocked");
    assert!(shell.wait_entered(1, Duration::from_secs(5)));
    ts.client
        .thread_interrupt(&thread.thread_id, Some("stop".to_owned()), Some(TIMEOUT))
        .unwrap();
    assert!(shell.wait_cancelled(1, Duration::from_secs(5)));
    let snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    // Late tool results after interrupt are discarded; no tool result message is appended.
    assert!(!snapshot.messages.iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolResult { .. }))
    }));
    // Thread remains usable after interrupt.
    send_user(&ts.client, &thread.thread_id, "new message");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "after-interrupt"
    ));
}

#[test]
fn e2e_tool_unavailable_notice_after_restart_and_fork_without_history_mutation() {
    let home = agos_testkit::TestHome::new();
    let phase1_driver: Arc<dyn ModelDriver> = mock_driver(vec![
        response_tool_calls(vec![("fake_echo", r#"{"text":"ping"}"#.to_owned())]),
        response_text(&["done"]),
    ]);
    let (server1, client1) = start_server(
        &home,
        base_config(&home),
        phase1_driver,
        None,
        Some(Box::new(|runtime| {
            assert!(register_fake_echo(runtime));
        })),
    );
    let bot = create_bot(&client1, None, None);
    let source = create_thread(&client1, &bot.bot_id, Some("notice-source"));
    send_user(&client1, &source.thread_id, "use echo");
    assert!(wait_thread_text(&client1, &source.thread_id, "done"));
    let before = client1
        .thread_get(
            &ThreadGetParams {
                thread_id: source.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(before.messages.len(), 4);
    server1.shutdown().unwrap();
    drop(client1);

    let recording = RecordingMock::new(vec![
        response_text(&["after-restart"]),
        response_text(&["after-fork"]),
    ]);
    let (server2, client2) = start_server(
        &home,
        base_config(&home),
        recording.clone() as Arc<dyn ModelDriver>,
        None,
        None,
    );
    let restored = client2
        .thread_get(
            &ThreadGetParams {
                thread_id: source.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(restored.messages.len(), 5);
    assert_eq!(&restored.messages[..4], &before.messages[..]);
    assert!(matches!(
        restored.messages[4].content.as_slice(),
        [ContentBlock::Special(special)]
            if special.kind == SpecialKind::ToolUnavailable
    ));
    send_user(&client2, &source.thread_id, "next");
    assert!(wait_thread_text(
        &client2,
        &source.thread_id,
        "after-restart"
    ));
    let fork = client2
        .thread_fork(
            &agos_protocol::ThreadForkParams {
                thread_id: source.thread_id.clone(),
                title: None,
                priority: None,
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    send_user(&client2, &fork.thread_id, "fork-next");
    assert!(wait_thread_text(&client2, &fork.thread_id, "after-fork"));
    let inputs = recording.inputs();
    assert_eq!(inputs.len(), 2);
    for input in &inputs {
        let notices: Vec<_> = input
            .messages()
            .iter()
            .flat_map(|message| message.content.iter())
            .filter_map(|block| match block {
                ContentBlock::Special(special) if special.kind == SpecialKind::ToolUnavailable => {
                    Some(special)
                }
                _ => None,
            })
            .collect();
        assert_eq!(notices.len(), 1);
        let SpecialPayload::ToolUnavailable(payload) = &notices[0].payload else {
            panic!("expected ToolUnavailable payload");
        };
        assert_eq!(payload.status, ToolUnavailableStatus::Unavailable);
        assert!(payload.tools.iter().any(|tool| tool == "fake_echo"));
        assert_eq!(notices[0].marker, "<agos_tool_unavailable>");
    }
    // The persistent canonical block is appended once at recovery/fork and old
    // blocks are retained read-only; no per-request temporary injection exists.
    let after = client2
        .thread_get(
            &ThreadGetParams {
                thread_id: source.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(&after.messages[..4], &before.messages[..]);
    let notice_count = after
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ToolUnavailable))
        .count();
    assert_eq!(notice_count, 1);
    assert!(after.messages.iter().all(|message| {
        message.content.iter().all(|block| {
            block
                .text_content()
                .is_none_or(|text| !text.contains("<agos_tool_unavailable>"))
        })
    }));
    let fork_snapshot = client2
        .thread_get(
            &ThreadGetParams {
                thread_id: fork.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(fork_snapshot.messages.len(), after.messages.len() + 3);
    assert_eq!(
        fork_snapshot.messages[..after.messages.len()]
            .iter()
            .map(|message| message.id.clone())
            .collect::<Vec<_>>(),
        after
            .messages
            .iter()
            .map(|message| message.id.clone())
            .collect::<Vec<_>>()
    );
    assert!(
        fork_snapshot
            .messages
            .iter()
            .all(|message| message.thread_id == fork.thread_id)
    );
    assert!(matches!(
        fork_snapshot.messages[after.messages.len()].content.as_slice(),
        [ContentBlock::Special(special)] if special.kind == SpecialKind::ForkHint
    ));
    let fork_notice_count = fork_snapshot
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter(|block| matches!(block, ContentBlock::Special(special) if special.kind == SpecialKind::ToolUnavailable))
        .count();
    assert_eq!(fork_notice_count, 1);
    server2.shutdown().unwrap();
}

fn tool_result_contents(input: &agos_model::ModelInput) -> Vec<String> {
    input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect()
}

fn job_id_from_running_result(content: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(content).ok()?;
    if value.get("status").and_then(|v| v.as_str()) != Some("running") {
        return None;
    }
    value
        .get("job_id")
        .and_then(|v| v.as_str())
        .map(str::to_owned)
}

#[test]
fn e2e_fake_subagent_background_wait_success_suppresses_notification() {
    let controller = FakeSubagent::new();
    controller.schedule_block();
    let controller_for_tools = controller.clone();
    let driver = FnDriver::new("wait-driver", move |input, _index| {
        let results = tool_result_contents(input);
        if let Some(last) = results.last() {
            if let Some(job_id) = job_id_from_running_result(last) {
                return response_tool_calls(vec![(
                    "wait",
                    serde_json::json!({"job_id": job_id, "timeout_ms": 5000}).to_string(),
                )]);
            }
            if last.contains("\"status\":\"ok\"") {
                return response_text(&["wait-ok"]);
            }
        }
        response_tool_calls(vec![(
            "fake_subagent",
            r#"{"prompt":"child job","background":true}"#.to_owned(),
        )])
    });
    let ts = TestServer::start_with(driver.clone() as Arc<dyn ModelDriver>, move |runtime| {
        assert!(controller_for_tools.register(runtime, "fake_subagent"));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "wait for child");
    assert!(controller.wait_children(1, Duration::from_secs(5)));
    let child = controller.child_ids()[0].clone();
    let waiting = wait_until(Duration::from_secs(5), || {
        let engine = ts.server.tools().engine();
        engine
            .jobs()
            .iter()
            .any(|job| !engine.job_waiters(&job.job_id).is_empty())
    });
    assert!(waiting, "wait tool did not register as job waiter");
    assert!(controller.complete(&child, "child-out"));
    assert!(wait_thread_text(&ts.client, &thread.thread_id, "wait-ok"));
    let engine = ts.server.tools().engine();
    let job = engine.jobs().into_iter().next().expect("job");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert_eq!(
        job.notification_state,
        ToolNotificationState::ConsumedByWait
    );
    let snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(!snapshot.messages.iter().any(|message| {
        message.item_type == Some(agos_domain::ItemType::Synthetic)
            && message.content.iter().any(|block| {
                block
                    .text_content()
                    .is_some_and(|text| text.contains("job_"))
            })
    }));
}

#[test]
fn e2e_fake_subagent_failure_and_interrupt_cancellation() {
    let controller = FakeSubagent::new();
    controller.schedule_fail(None, "child failed hard");
    let controller_for_tools = controller.clone();
    let driver = FnDriver::new("subagent-fail", move |input, _index| {
        let results = tool_result_contents(input);
        if !results.is_empty() {
            return response_text(&["after-fail"]);
        }
        response_tool_calls(vec![(
            "fake_subagent",
            r#"{"prompt":"failing job"}"#.to_owned(),
        )])
    });
    let ts = TestServer::start_with(driver as Arc<dyn ModelDriver>, move |runtime| {
        assert!(controller_for_tools.register(runtime, "fake_subagent"));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "fail please");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "after-fail"
    ));
    let snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(snapshot.messages.iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolResult {
                    is_error: true,
                    content,
                    ..
                } if content.contains("child failed hard")
            )
        })
    }));
    drop(ts);

    // Interrupt cancels an in-flight fake subagent job/child.
    let controller2 = FakeSubagent::new();
    controller2.schedule_block();
    let controller2_tools = controller2.clone();
    let driver2 = mock_driver(vec![response_tool_calls(vec![(
        "fake_subagent",
        r#"{"prompt":"blocked child"}"#.to_owned(),
    )])]);
    let ts2 = TestServer::start_with(driver2, move |runtime| {
        assert!(controller2_tools.register(runtime, "fake_subagent"));
    });
    let bot2 = create_bot(&ts2.client, None, None);
    let thread2 = create_thread(&ts2.client, &bot2.bot_id, None);
    send_user(&ts2.client, &thread2.thread_id, "block child");
    assert!(controller2.wait_children(1, Duration::from_secs(5)));
    let child2 = controller2.child_ids()[0].clone();
    ts2.client
        .thread_interrupt(&thread2.thread_id, Some("cancel".to_owned()), Some(TIMEOUT))
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        ts2.server
            .tools()
            .engine()
            .subagent(&child2)
            .is_some_and(|sub| sub.status == SubagentStatus::Cancelled)
    }));
}
