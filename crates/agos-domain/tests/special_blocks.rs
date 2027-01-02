//! Domain tests for canonical special blocks (INV-MOD-6) and core ledger events.

use agos_domain::special::*;
use agos_domain::*;
use serde_json::json;
use std::sync::Arc;

fn generator() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn ids(g: &DeterministicIdGenerator) -> (BotId, ThreadId, MessageId, ToolCallId, TurnId) {
    (
        g.next_bot_id(),
        g.next_thread_id(),
        g.next_message_id(),
        g.next_tool_call_id(),
        g.next_turn_id(),
    )
}

fn memory_context_payload() -> SpecialPayload {
    SpecialPayload::MemoryContext(MemoryContextPayload {
        body: "<memory_rules>rules</memory_rules><memory_index>F-0001</memory_index>".to_owned(),
    })
}

fn all_payloads(g: &DeterministicIdGenerator) -> Vec<SpecialPayload> {
    let (_, thread_id, _, call_id, turn_id) = ids(g);
    let child_id = g.next_thread_id();
    vec![
        memory_context_payload(),
        SpecialPayload::MemoryChange(MemoryChangeBlock {
            from_revision: 1,
            to_revision: 3,
            tier: MemoryChangeTier::Details,
            changes: vec![MemoryChangeEntry {
                op: MemoryChangeOp::Added,
                ref_id: "F-0001".to_owned(),
                kind: "facts".to_owned(),
                page: "facts.md".to_owned(),
                summary: "added fact".to_owned(),
                related: vec!["R-0001".to_owned()],
            }],
            pages: vec![MemoryChangePage {
                page: "facts.md".to_owned(),
                kind: "facts".to_owned(),
                summary: "one page changed".to_owned(),
            }],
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
            tools: vec!["old_a".to_owned(), "old_b".to_owned()],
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
            title: Some("forked work".to_owned()),
            message: FORK_HINT_MESSAGE.to_owned(),
        }),
        SpecialPayload::RestartNotice(RestartNoticePayload {
            attempt: 1,
            message: RESTART_NOTICE_MESSAGE.to_owned(),
        }),
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: None,
            message: "terminal failure".to_owned(),
            retryable: false,
        }),
        SpecialPayload::Correction(CorrectionPayload {
            previous_error: "invalid json".to_owned(),
            task_ref: CorrectionTaskRef {
                root_turn_id: turn_id.clone(),
                thread_id: thread_id.clone(),
                task_tag: Some(TaskTag::new("internal/collect")),
            },
            correction_attempt: 1,
        }),
        SpecialPayload::TaskInstruction(TaskInstructionPayload {
            task_kind: TaskInstructionKind::Collect,
            task_version: "collect@4".to_owned(),
            body: "collect instruction body".to_owned(),
        }),
        SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: "do subagent work".to_owned(),
            parent_thread_id: thread_id.clone(),
            description: Some("subtask".to_owned()),
        }),
        SpecialPayload::JobNotification(JobNotificationPayload {
            job_id: call_id.clone(),
            call_id: call_id.clone(),
            tool_name: "fake_shell".to_owned(),
            status: JobNotificationStatus::Completed,
            notice: "job_completed".to_owned(),
            output: Some("done".to_owned()),
            error: None,
            timeout: Some(false),
            truncated: Some(false),
            child_thread_id: None,
            description: Some("job".to_owned()),
            restart_cancel: None,
        }),
        SpecialPayload::SubagentNotification(SubagentNotificationPayload {
            child_thread_id: child_id,
            parent_thread_id: Some(thread_id.clone()),
            state: SubagentNotificationState::Completed,
            description: Some("subtask".to_owned()),
            body: "subagent result".to_owned(),
        }),
    ]
}

fn provenance_for(payload: &SpecialPayload) -> Provenance {
    match payload {
        SpecialPayload::MemoryContext(_) | SpecialPayload::MemoryChange(_) => Provenance::Memory,
        SpecialPayload::JobNotification(_) => Provenance::Tool {
            name: "fake_shell".to_owned(),
        },
        _ => Provenance::System,
    }
}

fn source_for(payload: &SpecialPayload) -> MessageSource {
    match payload {
        SpecialPayload::MemoryContext(_) | SpecialPayload::MemoryChange(_) => MessageSource::Memory,
        SpecialPayload::JobNotification(_) => MessageSource::Tool {
            name: "fake_shell".to_owned(),
        },
        SpecialPayload::SubagentNotification(payload) => MessageSource::Subthread {
            thread_id: payload.child_thread_id.clone(),
        },
        _ => MessageSource::System,
    }
}

fn special_message(g: &DeterministicIdGenerator, block: SpecialBlock) -> Message {
    let thread_id = g.next_thread_id();
    Message::from_parts(
        g.next_message_id(),
        thread_id,
        source_for(&block.payload),
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "special",
        None,
        Timestamp::from_unix_millis(10),
    )
}

#[test]
fn inv_mod_6_all_14_special_kinds_roundtrip_strict_wire_and_markers() {
    // INV-MOD-6: single Special variant with closed 14-kind typed payload + stable marker.
    let g = generator();
    let payloads = all_payloads(&g);
    assert_eq!(payloads.len(), SpecialKind::ALL.len());
    let mut seen_kinds = Vec::new();
    for payload in payloads {
        let kind = payload.kind();
        seen_kinds.push(kind);
        let block = SpecialBlock::new(payload, provenance_for(&payload_for_kind(&kind)))
            .expect("valid special block");
        assert_eq!(block.marker, block.payload.marker());
        let block_value = serde_json::to_value(&block).expect("serialize special block");
        assert_eq!(block_value["kind"], json!(kind.as_str()));
        assert_eq!(block_value["format_version"], json!(1));
        assert_eq!(block_value["marker"], json!(block.marker));
        let decoded: SpecialBlock =
            serde_json::from_value(block_value.clone()).expect("deserialize special block");
        assert_eq!(decoded, block);

        let content = ContentBlock::Special(block.clone());
        let content_value = serde_json::to_value(&content).expect("serialize content block");
        assert_eq!(content_value["type"], json!("special"));
        let decoded_content: ContentBlock =
            serde_json::from_value(content_value.clone()).expect("deserialize content block");
        assert_eq!(decoded_content, content);
    }
    seen_kinds.sort();
    let mut expected = SpecialKind::ALL.to_vec();
    expected.sort();
    assert_eq!(seen_kinds, expected);
}

fn payload_for_kind(kind: &SpecialKind) -> SpecialPayload {
    let g = generator();
    let (_, thread_id, _, call_id, turn_id) = ids(&g);
    match kind {
        SpecialKind::MemoryContext => memory_context_payload(),
        SpecialKind::MemoryChange => SpecialPayload::MemoryChange(MemoryChangeBlock {
            from_revision: 0,
            to_revision: 1,
            tier: MemoryChangeTier::Files,
            changes: vec![],
            pages: vec![MemoryChangePage {
                page: "facts.md".to_owned(),
                kind: "facts".to_owned(),
                summary: "changed".to_owned(),
            }],
            summary: None,
        }),
        SpecialKind::ToolPermissions => SpecialPayload::ToolPermissions(ToolPermissionsPayload {
            allowed: vec!["a".to_owned()],
            forbidden: vec![],
            message: "msg".to_owned(),
        }),
        SpecialKind::ToolUnavailable => SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
            status: ToolUnavailableStatus::Unavailable,
            message: TOOL_UNAVAILABLE_MESSAGE.to_owned(),
            tools: vec!["t1".to_owned()],
        }),
        SpecialKind::BackgroundTaskSnapshot => {
            SpecialPayload::BackgroundTaskSnapshot(BackgroundTaskSnapshotPayload {
                source_thread_id: thread_id,
                jobs: vec![BackgroundTaskJob {
                    job_id: call_id.clone(),
                    call_id: call_id.clone(),
                    tool_name: "t".to_owned(),
                    job_type: None,
                    status: JobStatus::Running,
                    child_thread_id: None,
                    description: None,
                }],
            })
        }
        SpecialKind::UnfinishedToolCalls => {
            SpecialPayload::UnfinishedToolCalls(UnfinishedToolCallsPayload {
                calls: vec![UnfinishedToolCall {
                    call_id: call_id.clone(),
                    tool_name: "t".to_owned(),
                    reason: UNFINISHED_TOOL_CALL_REASON.to_owned(),
                }],
            })
        }
        SpecialKind::ForkHint => SpecialPayload::ForkHint(ForkHintPayload {
            source_thread_id: thread_id,
            title: None,
            message: FORK_HINT_MESSAGE.to_owned(),
        }),
        SpecialKind::RestartNotice => SpecialPayload::RestartNotice(RestartNoticePayload {
            attempt: 1,
            message: RESTART_NOTICE_MESSAGE.to_owned(),
        }),
        SpecialKind::ErrorContext => SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: Some("code".to_owned()),
            message: "msg".to_owned(),
            retryable: false,
        }),
        SpecialKind::Correction => SpecialPayload::Correction(CorrectionPayload {
            previous_error: "err".to_owned(),
            task_ref: CorrectionTaskRef {
                root_turn_id: turn_id,
                thread_id,
                task_tag: None,
            },
            correction_attempt: 1,
        }),
        SpecialKind::TaskInstruction => SpecialPayload::TaskInstruction(TaskInstructionPayload {
            task_kind: TaskInstructionKind::Recall,
            task_version: "recall@2".to_owned(),
            body: "instruction".to_owned(),
        }),
        SpecialKind::SubagentPrompt => SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: "prompt".to_owned(),
            parent_thread_id: thread_id,
            description: None,
        }),
        SpecialKind::JobNotification => SpecialPayload::JobNotification(JobNotificationPayload {
            job_id: call_id.clone(),
            call_id,
            tool_name: "t".to_owned(),
            status: JobNotificationStatus::Running,
            notice: "job_running".to_owned(),
            output: None,
            error: None,
            timeout: None,
            truncated: None,
            child_thread_id: None,
            description: None,
            restart_cancel: None,
        }),
        SpecialKind::SubagentNotification => {
            SpecialPayload::SubagentNotification(SubagentNotificationPayload {
                child_thread_id: thread_id.clone(),
                parent_thread_id: Some(thread_id),
                state: SubagentNotificationState::Failed,
                description: None,
                body: "body".to_owned(),
            })
        }
    }
}

#[test]
fn inv_mod_6_special_blocks_reject_unknown_fields_kinds_versions_and_bad_markers() {
    // INV-MOD-6: strict server-side wire validation; unknown extra fields fail closed.
    let g = generator();
    let block = SpecialBlock::new(memory_context_payload(), Provenance::Memory).expect("valid");
    let mut value = serde_json::to_value(&block).expect("json");

    let mut unknown_field = value.clone();
    unknown_field["extra"] = json!(true);
    assert!(serde_json::from_value::<SpecialBlock>(unknown_field).is_err());

    let mut unknown_kind = value.clone();
    unknown_kind["kind"] = json!("NoSuchKind");
    assert!(serde_json::from_value::<SpecialBlock>(unknown_kind).is_err());

    let mut unknown_version = value.clone();
    unknown_version["format_version"] = json!(2);
    assert!(serde_json::from_value::<SpecialBlock>(unknown_version).is_err());

    let mut bad_marker = value.clone();
    bad_marker["marker"] = json!("<agos_wrong>");
    assert!(serde_json::from_value::<SpecialBlock>(bad_marker).is_err());

    let mut bad_provenance = value.clone();
    bad_provenance["provenance"] = json!({"kind": "user"});
    assert!(serde_json::from_value::<SpecialBlock>(bad_provenance).is_err());

    let mut missing_payload_field = value.clone();
    missing_payload_field["payload"] = json!({});
    assert!(serde_json::from_value::<SpecialBlock>(missing_payload_field).is_err());

    let mut extra_payload_field = value.clone();
    extra_payload_field["payload"]["extra"] = json!(1);
    assert!(serde_json::from_value::<SpecialBlock>(extra_payload_field).is_err());

    let mut wrong_payload_kind = value.clone();
    wrong_payload_kind["payload"] = json!({
        "allowed": ["a"], "forbidden": [], "message": "m"
    });
    assert!(serde_json::from_value::<SpecialBlock>(wrong_payload_kind).is_err());

    value["payload"]["body"] = json!("<agos_memory_context>oops</agos_memory_context>");
    assert!(serde_json::from_value::<SpecialBlock>(value).is_err());

    // Empty payload/body rejected.
    assert!(
        SpecialBlock::new(
            SpecialPayload::MemoryContext(MemoryContextPayload {
                body: String::new()
            }),
            Provenance::Memory
        )
        .is_err()
    );

    // TaskInstruction marker must match task_kind.
    let task = SpecialBlock::new(
        SpecialPayload::TaskInstruction(TaskInstructionPayload {
            task_kind: TaskInstructionKind::Collect,
            task_version: "collect@4".to_owned(),
            body: "body".to_owned(),
        }),
        Provenance::System,
    )
    .expect("valid");
    assert_eq!(task.marker, MEMORY_COLLECT_MARKER);
    let mut task_value = serde_json::to_value(&task).expect("json");
    task_value["marker"] = json!(MEMORY_RECALL_MARKER);
    assert!(serde_json::from_value::<SpecialBlock>(task_value).is_err());

    // ErrorContext retryable true and ToolUnavailable unsorted tools rejected.
    let mut err = serde_json::to_value(
        SpecialBlock::new(
            SpecialPayload::ErrorContext(ErrorContextPayload {
                agos_code: None,
                message: "m".to_owned(),
                retryable: false,
            }),
            Provenance::System,
        )
        .expect("valid"),
    )
    .expect("json");
    err["payload"]["retryable"] = json!(true);
    assert!(serde_json::from_value::<SpecialBlock>(err).is_err());

    let tool = SpecialBlock::new(
        SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
            status: ToolUnavailableStatus::Unavailable,
            message: TOOL_UNAVAILABLE_MESSAGE.to_owned(),
            tools: vec!["a".to_owned(), "b".to_owned()],
        }),
        Provenance::System,
    )
    .expect("valid");
    let mut tool_value = serde_json::to_value(&tool).expect("json");
    tool_value["payload"]["tools"] = json!(["b", "a"]);
    assert!(serde_json::from_value::<SpecialBlock>(tool_value).is_err());

    let _ = g;
}

#[test]
fn inv_mod_6_special_message_constraints_and_history_text_filter() {
    // INV-MOD-6: single block per synthetic non-assistant message; text window excludes special bodies.
    let g = generator();
    let block = SpecialBlock::new(memory_context_payload(), Provenance::Memory).expect("block");
    let thread_id = g.next_thread_id();
    let message = special_message(&g, block.clone());
    assert!(validate_special_message(&message).is_ok());

    // Mixed content rejected.
    let mut mixed = message.clone();
    mixed
        .content
        .push(ContentBlock::text("user text", Provenance::User));
    assert!(validate_special_message(&mixed).is_err());

    // Two special blocks rejected.
    let mut two = message.clone();
    two.content.push(ContentBlock::Special(block.clone()));
    assert!(validate_special_message(&two).is_err());

    // Non-synthetic item type rejected.
    let mut user_item = message.clone();
    user_item.item_type = Some(ItemType::User);
    assert!(validate_special_message(&user_item).is_err());

    // Assistant/source mismatch rejected.
    let mut assistant = message.clone();
    assistant.source = MessageSource::Model;
    assert!(validate_special_message(&assistant).is_err());
    let mut wrong_source = message.clone();
    wrong_source.source = MessageSource::System;
    assert!(validate_special_message(&wrong_source).is_err());

    // Plain messages remain valid.
    let plain = Message::new(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::User,
        vec![ContentBlock::text("hello", Provenance::User)],
        true,
        "plain",
        Timestamp::from_unix_millis(1),
    );
    assert!(validate_special_message(&plain).is_ok());

    // with_thread_id preserves structured special content.
    let viewed = message.with_thread_id(g.next_thread_id());
    assert_eq!(viewed.content, message.content);
    assert_ne!(viewed.thread_id, message.thread_id);

    // filter_history text window contains ordinary Text only; structured special remains in messages.
    let special_msg = Message::from_parts(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::Memory,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "memory_context",
        None,
        Timestamp::from_unix_millis(2),
    );
    let segment = Arc::new(HistorySegment::new(
        g.next_segment_id(),
        thread_id.clone(),
        None,
        vec![],
        vec![plain, special_msg],
    ));
    let history = LogicalHistory::from_segment(segment);
    let page = filter_history(&history, &HistoryQuery::default());
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.text, "hello");
    assert_eq!(page.total_chars, 5);
    assert!(matches!(
        page.messages[1].content[0],
        ContentBlock::Special(_)
    ));
}

#[test]
fn inv_pers_12_core_ledger_and_core_state_event_wire_is_strict_and_roundtrips() {
    // INV-PERS-12 / INV-PLG-6: thread.hook_executed and thread.core_state_updated
    // validate core-defined fields and round-trip Thread/RootTurn/Message scopes.
    let g = generator();
    let (_, thread_id, message_id, _, _) = ids(&g);
    let _ = thread_id;
    for (scope, json_scope, stage) in [
        (
            CoreHookScope::Thread,
            json!({"kind": "thread"}),
            CoreHookStage::ThreadInit,
        ),
        (
            CoreHookScope::RootTurn {
                trigger_message_id: message_id.clone(),
            },
            json!({"kind": "root_turn", "trigger_message_id": message_id}),
            CoreHookStage::FirstModelRequest,
        ),
        (
            CoreHookScope::Message {
                message_id: message_id.clone(),
            },
            json!({"kind": "message", "message_id": message_id}),
            CoreHookStage::InboxDelivered,
        ),
    ] {
        let outcome = if stage == CoreHookStage::InboxDelivered {
            CoreHookOutcome::Observed
        } else {
            CoreHookOutcome::Empty
        };
        let record = CoreHookExecution::new(
            scope,
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            stage,
            0,
            outcome,
            vec![],
        )
        .expect("valid record");
        let payload = EventPayload::ThreadHookExecuted(record.clone());
        let value = serde_json::to_value(payload.clone()).expect("payload json");
        assert_eq!(value["kind"], json!("thread.hook_executed"));
        assert_eq!(value["payload"]["scope"], json_scope);
        assert_eq!(value["payload"]["owner"]["kind"], json!("plugin"));
        assert_eq!(value["payload"]["owner"]["plugin_id"], json!("memory"));
        assert_eq!(value["payload"]["stage"], json!(stage.as_str()));
        let decoded: EventPayload = serde_json::from_value(value).expect("decode payload");
        assert_eq!(decoded, payload);
    }

    // Core-owned state is a closed structured object and rejects invalid bounds.
    let state = CoreThreadState {
        permissions: Some(CorePermissionsState {
            allowed: vec!["read".to_owned()],
            forbidden: vec![],
            applied: true,
        }),
        ..CoreThreadState::default()
    };
    let payload = EventPayload::ThreadCoreStateUpdated(
        ThreadCoreStateUpdatedPayload::new(state).expect("valid state"),
    );
    let value = serde_json::to_value(&payload).expect("payload json");
    assert_eq!(value["kind"], json!("thread.core_state_updated"));
    let decoded: EventPayload = serde_json::from_value(value).expect("decode payload");
    assert_eq!(decoded, payload);

    // Validation failures: stage/scope mismatch, duplicate permissions, bad tokens.
    assert!(
        CoreHookExecution::new(
            CoreHookScope::Message {
                message_id: message_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::ThreadInit,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::Thread,
            CoreHookOwner::Core {
                stage: CoreHookStage::ForkInit,
            },
            CoreHookStage::ThreadInit,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::Thread,
            CoreHookOwner::Plugin {
                plugin_id: "bad id".to_owned(),
            },
            CoreHookStage::ThreadInit,
            0,
            CoreHookOutcome::Empty,
            vec![],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::Thread,
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::ThreadInit,
            0,
            CoreHookOutcome::Appended,
            vec![],
        )
        .is_err()
    );
    assert!(
        CoreThreadState {
            permissions: Some(CorePermissionsState {
                allowed: vec!["read".to_owned(), "read".to_owned()],
                forbidden: vec![],
                applied: true,
            }),
            ..CoreThreadState::default()
        }
        .validate()
        .is_err()
    );
    // Occurrence, outcome-by-stage and block_ids rules are strict.
    assert!(
        CoreHookExecution::new(
            CoreHookScope::Thread,
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::ThreadInit,
            1,
            CoreHookOutcome::Empty,
            vec![],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::RootTurn {
                trigger_message_id: message_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::FirstModelRequest,
            0,
            CoreHookOutcome::GatePending,
            vec![],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::RootTurn {
                trigger_message_id: message_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::TurnSettled,
            0,
            CoreHookOutcome::Appended,
            vec![message_id.clone()],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::Thread,
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::ThreadInit,
            1,
            CoreHookOutcome::Appended,
            vec![message_id.clone()],
        )
        .is_err()
    );
    assert!(
        CoreHookExecution::new(
            CoreHookScope::RootTurn {
                trigger_message_id: message_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::FirstModelRequest,
            0,
            CoreHookOutcome::Failed,
            vec![message_id.clone()],
        )
        .is_err()
    );
}

#[test]
fn inv_plg_1_plugin_id_deserialize_enforces_strict_token_validation() {
    // INV-PLG-1: PluginId wire deserialization cannot bypass PluginId::new.
    let valid: PluginId = serde_json::from_value(json!("memory")).expect("valid plugin id");
    assert_eq!(valid.as_str(), "memory");
    for bad in ["Memory", "a", "bad id", "core", "", "a".repeat(33).as_str()] {
        assert!(
            serde_json::from_value::<PluginId>(json!(bad)).is_err(),
            "bad plugin id accepted: {bad:?}"
        );
    }
}

#[test]
fn inv_mod_6_golden_error_and_tool_json_key_order() {
    // INV-MOD-6: deterministic fixed JSON shapes for ErrorContext / ToolUnavailable payloads.
    let g = generator();
    let (_, _, _, _, _) = ids(&g);
    let err = SpecialBlock::new(
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: None,
            message: "boom".to_owned(),
            retryable: false,
        }),
        Provenance::System,
    )
    .expect("valid");
    let value = serde_json::to_value(&err).expect("json");
    assert_eq!(
        value["payload"],
        json!({"agos_code": null, "message": "boom", "retryable": false})
    );

    let tool = SpecialBlock::new(
        SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
            status: ToolUnavailableStatus::Available,
            message: TOOL_AVAILABLE_MESSAGE.to_owned(),
            tools: vec!["t1".to_owned()],
        }),
        Provenance::System,
    )
    .expect("valid");
    let value = serde_json::to_value(&tool).expect("json");
    assert_eq!(
        value["payload"],
        json!({
            "status": "available",
            "message": TOOL_AVAILABLE_MESSAGE,
            "tools": ["t1"]
        })
    );
}

#[test]
fn inv_thr_10_sanitize_markers_neutralizes_free_text_before_validation() {
    // INV-THR-10 / INV-MOD-6: user/model-controlled free text containing outer
    // markers is deterministically neutralized before strict validation, so
    // building a special block never panics and the raw marker is rejected.
    let g = generator();
    let (_, thread_id, _, call_id, turn_id) = ids(&g);
    let child_id = g.next_thread_id();
    let task_ref = CorrectionTaskRef {
        root_turn_id: turn_id,
        thread_id: thread_id.clone(),
        task_tag: None,
    };
    let payloads = vec![
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: format!("{MEMORY_CONTEXT_MARKER} body"),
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
            summary: Some(format!("{MEMORY_CHANGE_MARKER} block summary")),
        }),
        SpecialPayload::ForkHint(ForkHintPayload {
            source_thread_id: thread_id.clone(),
            title: Some(format!(
                "{FORK_HINT_MARKER} and {JOB_NOTIFICATION_MARKER} title"
            )),
            message: FORK_HINT_MESSAGE.to_owned(),
        }),
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: Some(format!("{ERROR_CONTEXT_MARKER} code")),
            message: format!("{ERROR_CONTEXT_MARKER} boom"),
            retryable: false,
        }),
        SpecialPayload::Correction(CorrectionPayload {
            previous_error: format!("{CORRECTION_MARKER} invalid"),
            task_ref,
            correction_attempt: 1,
        }),
        SpecialPayload::TaskInstruction(TaskInstructionPayload {
            task_kind: TaskInstructionKind::Recall,
            task_version: "v1".to_owned(),
            body: format!("{MEMORY_RECALL_MARKER} user text {MEMORY_TIDY_MARKER}"),
        }),
        SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: format!("{SUBAGENT_PROMPT_MARKER} prompt"),
            parent_thread_id: thread_id.clone(),
            description: Some(format!("{SUBAGENT_PROMPT_MARKER} description")),
        }),
        SpecialPayload::JobNotification(JobNotificationPayload {
            job_id: call_id.clone(),
            call_id: call_id.clone(),
            tool_name: "fake_shell".to_owned(),
            status: JobNotificationStatus::Completed,
            notice: "job_completed".to_owned(),
            output: Some(format!("{JOB_NOTIFICATION_MARKER} output")),
            error: Some(format!("{JOB_NOTIFICATION_MARKER} error")),
            timeout: Some(false),
            truncated: None,
            child_thread_id: None,
            description: None,
            restart_cancel: None,
        }),
        SpecialPayload::SubagentNotification(SubagentNotificationPayload {
            child_thread_id: child_id,
            parent_thread_id: Some(thread_id.clone()),
            state: SubagentNotificationState::Completed,
            description: None,
            body: format!("{SUBAGENT_NOTIFICATION_MARKER} result"),
        }),
    ];
    for payload in payloads {
        // Strict construction rejects raw outer-marker payloads.
        assert!(
            SpecialBlock::new(payload.clone(), Provenance::System).is_err(),
            "raw marker must be rejected: {payload:?}"
        );
        let sanitized = payload.sanitize_markers();
        let block = SpecialBlock::new(sanitized.clone(), Provenance::System)
            .expect("sanitized payload validates");
        let text = serde_json::to_string(&block.payload).expect("payload json");
        for marker in ALL_SPECIAL_MARKERS {
            assert!(
                !text.contains(marker),
                "raw marker {marker} leaked in {text}"
            );
        }
        assert!(
            text.contains("&lt;agos_"),
            "sanitized text should escape marker tags: {text}"
        );
        // Sanitization is idempotent.
        assert_eq!(sanitized.clone().sanitize_markers(), sanitized);
    }
}
