//! Model special block rendering, normalization, fingerprint, and cache projection tests.

use agos_domain::*;
use agos_model::*;
use serde_json::json;

fn generator() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn payloads(g: &DeterministicIdGenerator) -> Vec<SpecialPayload> {
    let thread_id = g.next_thread_id();
    let call_id = g.next_tool_call_id();
    let turn_id = g.next_turn_id();
    let child = g.next_thread_id();
    vec![
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: "<memory_rules>r</memory_rules><memory_index>F-0001</memory_index>".to_owned(),
        }),
        SpecialPayload::MemoryChange(MemoryChangeBlock {
            from_revision: 0,
            to_revision: 2,
            tier: MemoryChangeTier::Details,
            changes: vec![MemoryChangeEntry {
                op: MemoryChangeOp::Added,
                ref_id: "F-0001".to_owned(),
                kind: "facts".to_owned(),
                page: "facts.md".to_owned(),
                summary: "added".to_owned(),
                related: vec![],
            }],
            pages: vec![],
            summary: Some("summary".to_owned()),
        }),
        SpecialPayload::ToolPermissions(ToolPermissionsPayload {
            allowed: vec!["memory_list".to_owned()],
            forbidden: vec!["fake_shell".to_owned()],
            message: "allowed tools only".to_owned(),
        }),
        SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
            status: ToolUnavailableStatus::Unavailable,
            message: TOOL_UNAVAILABLE_MESSAGE.to_owned(),
            tools: vec!["old_a".to_owned()],
        }),
        SpecialPayload::BackgroundTaskSnapshot(BackgroundTaskSnapshotPayload {
            source_thread_id: thread_id.clone(),
            jobs: vec![BackgroundTaskJob {
                job_id: call_id.clone(),
                call_id: call_id.clone(),
                tool_name: "fake_shell".to_owned(),
                job_type: Some(JobType::Shell),
                status: JobStatus::Running,
                child_thread_id: None,
                description: Some("job".to_owned()),
            }],
        }),
        SpecialPayload::UnfinishedToolCalls(UnfinishedToolCallsPayload {
            calls: vec![UnfinishedToolCall {
                call_id: call_id.clone(),
                tool_name: "fake_echo".to_owned(),
                reason: UNFINISHED_TOOL_CALL_REASON.to_owned(),
            }],
        }),
        SpecialPayload::ForkHint(ForkHintPayload {
            source_thread_id: thread_id.clone(),
            title: Some("title".to_owned()),
            message: FORK_HINT_MESSAGE.to_owned(),
        }),
        SpecialPayload::RestartNotice(RestartNoticePayload {
            attempt: 1,
            message: RESTART_NOTICE_MESSAGE.to_owned(),
        }),
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: None,
            message: "boom".to_owned(),
            retryable: false,
        }),
        SpecialPayload::Correction(CorrectionPayload {
            previous_error: "err".to_owned(),
            task_ref: CorrectionTaskRef {
                root_turn_id: turn_id,
                thread_id: thread_id.clone(),
                task_tag: Some(TaskTag::new("internal/collect")),
            },
            correction_attempt: 1,
        }),
        SpecialPayload::TaskInstruction(TaskInstructionPayload {
            task_kind: TaskInstructionKind::Tidy,
            task_version: "tidy@3".to_owned(),
            body: "tidy instruction body".to_owned(),
        }),
        SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: "subagent prompt".to_owned(),
            parent_thread_id: thread_id.clone(),
            description: Some("task".to_owned()),
        }),
        SpecialPayload::JobNotification(JobNotificationPayload {
            job_id: call_id.clone(),
            call_id: call_id.clone(),
            tool_name: "fake_shell".to_owned(),
            status: JobNotificationStatus::Completed,
            notice: "job_completed".to_owned(),
            output: Some("done".to_owned()),
            error: None,
            timeout: None,
            truncated: None,
            child_thread_id: None,
            description: None,
            restart_cancel: None,
        }),
        SpecialPayload::SubagentNotification(SubagentNotificationPayload {
            child_thread_id: child,
            parent_thread_id: Some(thread_id.clone()),
            state: SubagentNotificationState::Completed,
            description: Some("task".to_owned()),
            body: "result".to_owned(),
        }),
        SpecialPayload::Plugin(
            PluginBlockPayload::new(
                "probe",
                "probe.notice",
                "plugin visible body",
                Some(serde_json::from_value(json!({"kind": "probe"})).expect("json value")),
            )
            .expect("plugin payload"),
        ),
    ]
}

fn special_message(
    g: &DeterministicIdGenerator,
    payload: SpecialPayload,
    created_at_millis: u64,
) -> Message {
    let provenance = match &payload {
        SpecialPayload::MemoryContext(_) | SpecialPayload::MemoryChange(_) => Provenance::Memory,
        SpecialPayload::Plugin(payload) => Provenance::Plugin {
            plugin_id: payload.plugin_id.clone(),
        },
        _ => Provenance::System,
    };
    let block = SpecialBlock::new(payload, provenance).expect("valid special block");
    let thread_id = g.next_thread_id();
    let source = match &block.payload {
        SpecialPayload::MemoryContext(_) | SpecialPayload::MemoryChange(_) => MessageSource::Memory,
        SpecialPayload::Plugin(payload) => MessageSource::Plugin {
            plugin_id: payload.plugin_id.clone(),
        },
        _ => MessageSource::System,
    };
    Message::from_parts(
        g.next_message_id(),
        thread_id,
        source,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "special",
        None,
        Timestamp::from_unix_millis(created_at_millis),
    )
}

#[test]
fn inv_mod_6_render_all_14_core_and_plugin_kinds_marker_once_deterministic() {
    // INV-MOD-6 / INV-PLG-8: all core special blocks render with their stable
    // marker exactly once; Plugin blocks use render_plugin_block and never
    // render data into model-visible text.
    let g = generator();
    let all = payloads(&g);
    assert_eq!(all.len(), SpecialKind::ALL.len());
    for payload in all {
        let kind = payload.kind();
        let marker = payload.marker();
        let rendered = match &payload {
            SpecialPayload::Plugin(plugin) => {
                let rendered = render_plugin_block(plugin).expect("render plugin");
                assert!(rendered.contains(plugin.body.as_str()));
                assert!(
                    !rendered.contains("\"kind\""),
                    "data must not render: {rendered}"
                );
                assert!(render_special_block(kind, &payload).is_err());
                rendered
            }
            _ => render_special_block(kind, &payload).expect("render"),
        };
        assert_eq!(rendered.matches(&marker).count(), 1, "kind {kind}");
        assert!(rendered.starts_with(&marker));
        assert_eq!(
            rendered,
            match &payload {
                SpecialPayload::Plugin(payload) =>
                    render_plugin_block(payload).expect("render again"),
                _ => render_special_block(kind, &payload).expect("render again"),
            }
        );
        match &payload {
            SpecialPayload::MemoryContext(payload) => {
                assert!(rendered.contains(payload.body.as_str()));
            }
            SpecialPayload::TaskInstruction(payload) => {
                assert!(rendered.contains(payload.body.as_str()));
            }
            SpecialPayload::ErrorContext(_) => {
                assert!(rendered.contains(r#""agos_code":null"#));
                assert!(rendered.contains(r#""retryable":false"#));
            }
            SpecialPayload::ToolUnavailable(payload) => {
                assert!(rendered.contains(r#""message":"#));
                assert!(rendered.contains(r#""status":"unavailable""#));
                assert!(rendered.contains(r#""tools":["old_a"]"#));
                assert!(rendered.contains(payload.message.as_str()));
            }
            _ => {}
        }
    }
}

#[test]
fn inv_mod_6_render_rejects_empty_marker_injection_and_kind_mismatch() {
    // INV-MOD-6: empty bodies, marker-injected bodies, and kind mismatch fail closed.
    let empty = SpecialPayload::MemoryContext(MemoryContextPayload {
        body: String::new(),
    });
    assert!(render_special_block(SpecialKind::MemoryContext, &empty).is_err());
    let injected = SpecialPayload::MemoryContext(MemoryContextPayload {
        body: "<agos_memory_context>\ninner".to_owned(),
    });
    assert!(render_special_block(SpecialKind::MemoryContext, &injected).is_err());
    let ok = SpecialPayload::MemoryContext(MemoryContextPayload {
        body: "<memory_rules>r</memory_rules>".to_owned(),
    });
    assert!(render_special_block(SpecialKind::MemoryChange, &ok).is_err());
    let block = SpecialBlock::new(ok, Provenance::Memory).expect("valid");
    assert!(render_special(&block).is_ok());
}

#[test]
fn inv_mod_3_inv_mod_6_normalized_json_and_fingerprint_cover_special_blocks() {
    // INV-MOD-3 / INV-MOD-6: special blocks enter normalized JSON/fingerprint without envelope IDs/timestamps.
    let g = generator();
    let user = Message::new(
        g.next_message_id(),
        g.next_thread_id(),
        MessageSource::User,
        vec![ContentBlock::text("hello", Provenance::User)],
        true,
        "user",
        Timestamp::from_unix_millis(1),
    );
    let memory = SpecialPayload::MemoryContext(MemoryContextPayload {
        body: "<memory_rules>r</memory_rules>".to_owned(),
    });
    let special_a = special_message(&g, memory.clone(), 2);
    let input_a = ModelInput::new(vec![user.clone(), special_a.clone()]);
    let normalized = input_a.normalized_json();
    let content = &normalized["messages"][1]["content"][0];
    assert_eq!(content["type"], json!("special"));
    assert_eq!(content["kind"], json!("MemoryContext"));
    assert_eq!(content["format_version"], json!(1));
    assert_eq!(content["marker"], json!(MEMORY_CONTEXT_MARKER));
    assert_eq!(content["provenance"], json!({"kind": "memory"}));
    assert_eq!(normalized["messages"][1]["role"], json!("user"));
    let serialized = serde_json::to_string(&normalized).expect("json");
    for forbidden in [
        "\"id\"",
        "\"thread_id\"",
        "\"created_at\"",
        "\"wake\"",
        "\"dedup_key\"",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "leaked {forbidden}: {serialized}"
        );
    }

    // Different envelope IDs/timestamps => identical normalized/fingerprint.
    let g2 = generator();
    let user_b = Message::new(
        g2.next_message_id(),
        g2.next_thread_id(),
        MessageSource::User,
        vec![ContentBlock::text("hello", Provenance::User)],
        false,
        "other-dedup",
        Timestamp::from_unix_millis(999),
    );
    let special_b = special_message(&g2, memory.clone(), 999);
    let input_b = ModelInput::new(vec![user_b, special_b]);
    assert_eq!(input_a.normalized_json(), input_b.normalized_json());
    assert_eq!(input_a.fingerprint(), input_b.fingerprint());

    // Payload change or order change changes fingerprint.
    let changed = SpecialPayload::MemoryContext(MemoryContextPayload {
        body: "<memory_rules>different</memory_rules>".to_owned(),
    });
    let special_c = special_message(&g2, changed, 3);
    let input_c = ModelInput::new(vec![user.clone(), special_c]);
    assert_ne!(input_a.fingerprint(), input_c.fingerprint());
    let input_order = ModelInput::new(vec![special_message(&g2, memory, 4), user]);
    assert_ne!(input_a.fingerprint(), input_order.fingerprint());

    // Mock expect.subset matches special content.
    let script = MockScript::from_json_str(
        r#"{"steps":[{"expect":{"subset":{"messages":[{"role":"user"},{"role":"user","content":[{"type":"special","kind":"MemoryContext","marker":"<agos_memory_context>"}]}]}},"text_chunks":["ok"],"finish_reason":"stop"}]}"#,
    )
    .expect("script");
    let driver = MockDriver::new(script);
    let mut stream = driver.stream(input_a).expect("special expectation matches");
    let mut text = String::new();
    while let Some(event) = stream.next_event() {
        if let ModelEvent::TextDelta { delta } = event {
            text.push_str(&delta);
        }
    }
    assert_eq!(text, "ok");
}

#[test]
fn inv_mod_6_sanitized_special_text_renders_outer_marker_exactly_once() {
    // INV-MOD-6 / INV-THR-10: free text carrying outer marker tags is
    // neutralized before projection so the rendered block has one outer marker.
    let g = generator();
    let thread_id = g.next_thread_id();
    let call_id = g.next_tool_call_id();
    let turn_id = g.next_turn_id();
    let payloads = vec![
        SpecialPayload::TaskInstruction(TaskInstructionPayload {
            task_kind: TaskInstructionKind::Recall,
            task_version: "v1".to_owned(),
            body: format!("{MEMORY_RECALL_MARKER} user message {FORK_HINT_MARKER}"),
        }),
        SpecialPayload::ForkHint(ForkHintPayload {
            source_thread_id: thread_id.clone(),
            title: Some(format!("{FORK_HINT_MARKER} title")),
            message: FORK_HINT_MESSAGE.to_owned(),
        }),
        SpecialPayload::Correction(CorrectionPayload {
            previous_error: format!("{CORRECTION_MARKER} previous error"),
            task_ref: CorrectionTaskRef {
                root_turn_id: turn_id,
                thread_id: thread_id.clone(),
                task_tag: None,
            },
            correction_attempt: 1,
        }),
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: Some("bad_model".to_owned()),
            message: format!("{ERROR_CONTEXT_MARKER} blocked"),
            retryable: false,
        }),
        SpecialPayload::JobNotification(JobNotificationPayload {
            job_id: call_id.clone(),
            call_id: call_id.clone(),
            tool_name: "fake_shell".to_owned(),
            status: JobNotificationStatus::Completed,
            notice: "job_completed".to_owned(),
            output: Some(format!("{JOB_NOTIFICATION_MARKER} output")),
            error: None,
            timeout: None,
            truncated: None,
            child_thread_id: None,
            description: None,
            restart_cancel: None,
        }),
        SpecialPayload::SubagentNotification(SubagentNotificationPayload {
            child_thread_id: g.next_thread_id(),
            parent_thread_id: Some(thread_id),
            state: SubagentNotificationState::Completed,
            description: None,
            body: format!("{SUBAGENT_NOTIFICATION_MARKER} output"),
        }),
        SpecialPayload::MemoryChange(MemoryChangeBlock {
            from_revision: 0,
            to_revision: 1,
            tier: MemoryChangeTier::Details,
            changes: vec![MemoryChangeEntry {
                op: MemoryChangeOp::Added,
                ref_id: "F-0001".to_owned(),
                kind: "facts".to_owned(),
                page: "facts.md".to_owned(),
                summary: format!("{MEMORY_CHANGE_MARKER} summary"),
                related: vec![],
            }],
            pages: vec![],
            summary: None,
        }),
    ];
    for payload in payloads {
        let sanitized = payload.sanitize_markers();
        let kind = sanitized.kind();
        let marker = sanitized.marker();
        let rendered = render_special_block(kind, &sanitized).expect("render sanitized");
        assert_eq!(
            rendered.matches(&marker).count(),
            1,
            "outer marker must appear exactly once once sanitized: {rendered}"
        );
        assert!(rendered.contains("&lt;agos_"), "{rendered}");
    }
}
