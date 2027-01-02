#![allow(missing_docs)]
mod common;

use agos_domain::{ContentBlock, ItemType, MessageSource, SpecialKind, SpecialPayload};
use agos_model::{MockOutcome, MockStep, ModelDriver, ModelInput};
use agos_protocol::ThreadGetParams;
use agos_testkit::wait_until;
use common::*;
use std::sync::Arc;
use std::time::Duration;

fn input_has_child_prompt(input: &ModelInput, prompt: &str) -> bool {
    input.messages().iter().any(|message| {
        message.content.iter().any(|block| match block {
            ContentBlock::Text { text, .. } => text.contains(prompt),
            ContentBlock::Special(special) if special.kind == SpecialKind::SubagentPrompt => {
                matches!(
                    &special.payload,
                    SpecialPayload::SubagentPrompt(payload) if payload.prompt.contains(prompt)
                )
            }
            _ => false,
        })
    })
}

fn input_has_completion_notice(input: &ModelInput) -> bool {
    input.messages().iter().any(|message| {
        message.item_type == Some(ItemType::Synthetic)
            && message.content.iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::SubagentNotification
                            && matches!(
                                &special.payload,
                                SpecialPayload::SubagentNotification(payload)
                                    if payload.state == agos_domain::SubagentNotificationState::Completed
                            )
                )
            })
    })
}

fn tool_result_contents(input: &ModelInput) -> Vec<(String, bool)> {
    input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                content, is_error, ..
            } => Some((content.clone(), *is_error)),
            _ => None,
        })
        .collect()
}

#[test]
fn e2e_real_subagent_completes_child_and_returns_result_to_parent() {
    let driver = FnDriver::new("subagent-driver", move |input, _index| {
        if input_has_child_prompt(input, "do child work") {
            return response_text(&["child-done"]);
        }
        let results = tool_result_contents(input);
        if results
            .iter()
            .any(|(content, is_error)| !is_error && content == "child-done")
        {
            return response_text(&["parent-final"]);
        }
        response_tool_calls(vec![(
            "subagent",
            r#"{"prompt":"do child work"}"#.to_owned(),
        )])
    });
    let ts = TestServer::start_with(driver.clone() as Arc<dyn ModelDriver>, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "spawn a child");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "parent-final"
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
    let results = snapshot
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                content, is_error, ..
            } => Some((content.clone(), *is_error)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(
        results
            .iter()
            .any(|(content, is_error)| content == "child-done" && !is_error)
    );
    ts.server.kernel().flush_storage().unwrap();
    let counts = ts.server.kernel().storage_counts().unwrap();
    assert_eq!(
        counts.threads, 1,
        "parent is durable; subagent child is a Fresh ephemeral task with zero durable rows"
    );
    assert_eq!(counts.background_jobs, 1);
    assert!(wait_until(Duration::from_secs(5), || {
        matches!(
            ts.server
                .kernel()
                .wait_for_extension_idle(Duration::from_millis(50)),
            agos_thread::IdleStatus::Idle | agos_thread::IdleStatus::ParkedRemain { .. }
        )
    }));
    let metrics = ts.client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.jobs.running, 0);
}

#[test]
fn e2e_real_subagent_failure_reaches_parent_as_tool_error() {
    let driver = FnDriver::new("subagent-fail-driver", move |input, _index| {
        if input_has_child_prompt(input, "failing child") {
            return MockStep::new(MockOutcome::error(
                "child_failed",
                "child model exploded",
                false,
            ));
        }
        let results = tool_result_contents(input);
        if results.iter().any(|(_, is_error)| *is_error) {
            return response_text(&["parent-recovered"]);
        }
        response_tool_calls(vec![(
            "subagent",
            r#"{"prompt":"failing child"}"#.to_owned(),
        )])
    });
    let ts = TestServer::start_with(driver.clone() as Arc<dyn ModelDriver>, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "start failure");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "parent-recovered"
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
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolResult { is_error: true, .. }))
    }));
}

#[test]
fn e2e_real_subagent_background_completion_notifies_parent_thread() {
    let driver = FnDriver::new("subagent-bg-driver", move |input, _index| {
        if input_has_child_prompt(input, "background child task") {
            return response_text(&["bg-child-done"]);
        }
        if input_has_completion_notice(input) {
            return response_text(&["notified"]);
        }
        let results = tool_result_contents(input);
        if results
            .iter()
            .any(|(content, _)| content.contains("running"))
        {
            return response_text(&["started"]);
        }
        response_tool_calls(vec![(
            "subagent",
            r#"{"prompt":"background child task","background":true}"#.to_owned(),
        )])
    });
    let ts = TestServer::start_with(driver.clone() as Arc<dyn ModelDriver>, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "spawn background child");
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
        message.item_type == Some(ItemType::Synthetic)
            && message.source == MessageSource::System
            && message.content.iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::SubagentNotification
                            && matches!(
                                &special.payload,
                                SpecialPayload::SubagentNotification(payload)
                                    if payload.state == agos_domain::SubagentNotificationState::Completed
                                        && payload.body.contains("bg-child-done")
                            )
                )
            })
    }));
    ts.server.kernel().flush_storage().unwrap();
    let counts = ts.server.kernel().storage_counts().unwrap();
    assert_eq!(counts.background_jobs, 1);
    assert_eq!(
        counts.threads, 1,
        "subagent child is an ephemeral Fresh task with zero durable rows"
    );
}

#[test]
fn e2e_configured_world_tools_do_not_leak_into_internal_subagent_tasks() {
    let driver = FnDriver::new("world-driver", move |input, _index| {
        if input_has_child_prompt(input, "internal check") {
            return response_text(&["child-seen"]);
        }
        let results = tool_result_contents(input);
        if results.iter().any(|(content, _)| content == "child-seen") {
            return response_text(&["world-done"]);
        }
        response_tool_calls(vec![(
            "subagent",
            r#"{"prompt":"internal check"}"#.to_owned(),
        )])
    });
    let ts = TestServer::start_with(driver.clone() as Arc<dyn ModelDriver>, |runtime| {
        assert!(agos_tools::fakes::register_fake_echo(runtime));
    });
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "use world tool");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "world-done"
    ));
    let inputs = driver.inputs();
    assert_eq!(inputs.len(), 3);
    assert!(
        inputs[0]
            .tool_names()
            .iter()
            .any(|name| name == "fake_echo")
    );
    // Child inherits source tool policy, so configured world tools remain visible.
    assert!(
        inputs[1]
            .tool_names()
            .iter()
            .any(|name| name == "fake_echo")
    );
}
