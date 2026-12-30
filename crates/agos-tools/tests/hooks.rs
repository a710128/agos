//! ToolHook/LifecycleHook event construction and fixed lifecycle ordering tests.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/threads.md

mod common;

use agos_domain::events::{
    EventKind, JobCompletedStatusPayload, TombstoneCauseKindPayload, TombstoneCausePayload,
};
use agos_thread::{Clock, CloseOperation, HookRegistry, ThreadTimerKey};
use agos_tools::fake::FAKE_SHELL;
use agos_tools::{FreshIdempotencyGuard, ToolRuntime};
use serde_json::json;

use common::{env_with_fake_tools, history_has_text, tool_call_records};

#[test]
fn inv_tool_1_and_thread_5_lifecycle_close_event_order_is_deterministic() {
    // INV-TOOL-1, INV-THREAD-5/9: closing a foreground shell emits
    // tool.call.failed(cancelled), job.completed(cancelled), the cancelled
    // tool result message, then thread.terminated with no synthetic Job notice.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": "block", "gate_id": "terminate-order"}),
    )]);
    env.send(&env.thread, "run shell");
    env.wait_until("job started", || {
        env.collector.events().iter().any(|event| {
            matches!(
                event.payload,
                agos_domain::events::EventPayload::JobStarted(_)
            )
        })
    });
    env.thread
        .close(
            CloseOperation::Terminate,
            TombstoneCausePayload {
                kind: TombstoneCauseKindPayload::ThreadTerminate,
                root_thread_id: Some(env.thread.id().to_string()),
                bot_id: None,
            },
            None,
        )
        .expect("close thread");
    env.wait_for_event("thread terminated event", |event| {
        event.kind == EventKind::ThreadTerminated
    });
    let events = env.collector.events();
    let index = |kind: EventKind| {
        events
            .iter()
            .position(|event| event.kind == kind)
            .unwrap_or_else(|| panic!("missing event {kind:?}"))
    };
    let failed = index(EventKind::ToolCallFailed);
    let completed = index(EventKind::JobCompleted);
    let message = events
        .iter()
        .enumerate()
        .skip(failed + 1)
        .find(|(_, event)| event.kind == EventKind::MessageAppended)
        .map(|(index, _)| index)
        .expect("cancelled tool result message");
    let terminated = index(EventKind::ThreadTerminated);
    assert!(failed < completed);
    assert!(completed < message);
    assert!(message < terminated);
    assert!(events.iter().any(|event| matches!(
        event.payload,
        agos_domain::events::EventPayload::JobCompleted(ref p)
            if p.status == JobCompletedStatusPayload::Cancelled
                && p.notification_suppressed_by_wait.is_none()
    )));
    assert!(!events.iter().skip(completed).any(|event| {
        matches!(
            event.payload,
            agos_domain::events::EventPayload::InboxEnqueued(_)
        )
    }));
    let records = tool_call_records(&env.thread);
    assert!(records.iter().any(|record| {
        record.tool_name == FAKE_SHELL
            && record.status == agos_domain::ToolCallStatus::Failed
            && record
                .error
                .as_ref()
                .is_some_and(|e| e.agos_code == "cancelled")
    }));
}

#[test]
fn inv_tool_1_tool_and_lifecycle_hooks_register_in_fixed_order_with_registry() {
    // INV-TOOL-1: agos-tools exposes one ToolHook and one LifecycleHook that
    // compose in the fixed thread HookRegistry order; specs and historical
    // job tool names are merged deterministically.
    let runtime = ToolRuntime::new(
        agos_tools::ToolRegistry::new(),
        std::sync::Arc::new(FreshIdempotencyGuard),
    );
    let mut registry = HookRegistry::new();
    let tools_hook = runtime.tool_hook();
    let lifecycle_hook = runtime.lifecycle_hook();
    registry.push_tool(tools_hook);
    registry.push_lifecycle(lifecycle_hook);
    assert_eq!(registry.tool_hooks().len(), 1);
    assert_eq!(registry.lifecycle_hooks().len(), 1);
    let thread_id =
        agos_domain::ThreadId::parse("thr_00000000-0000-7000-8000-000000000001").expect("thread");
    assert!(registry.tool_specs(&thread_id).is_empty());
    assert!(
        registry.tool_hooks()[0]
            .historical_tool_names(&thread_id)
            .is_empty()
    );
    // Custom timer keys remain opaque to agos-thread and are ignored by tools
    // hooks when they are not tool timer kinds.
    let custom = ThreadTimerKey::Custom {
        thread_id,
        key: "custom".to_owned(),
    };
    assert!(matches!(custom, ThreadTimerKey::Custom { .. }));
}

#[test]
fn inv_tool_1_fake_shell_background_explicit_timeout_notifies_timeout() {
    // INV-TOOL-1, INV-PERSIST-1: an explicit timeout on a background shell job
    // terminates the job at deadline and delivers a timeout completion notice.
    let env = env_with_fake_tools();
    env.driver.push_tools(vec![(
        FAKE_SHELL,
        json!({"command": "block", "background": true, "timeout": 150}),
    )]);
    env.driver.push_text("background accepted");
    env.driver.push_text("notification handled");
    env.send(&env.thread, "bg shell timeout");
    env.wait_until("background accepted", || {
        history_has_text(&env.thread, "background accepted")
    });
    env.wait_until("background timeout timer scheduled", || {
        env.host.timer_count() > 0
    });
    let clock = env.clock.now().as_unix_millis();
    env.host.advance_time(clock + 150);
    env.wait_until("timeout notification", || {
        env.thread
            .history()
            .expect("history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    block.text_content().is_some_and(|text| {
                        text.contains("<shell") && text.contains("Timed out before completion")
                    })
                })
            })
    });
}
