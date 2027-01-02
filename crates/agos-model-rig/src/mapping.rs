//! Neutral `ModelInput` to rig request conversion and output metadata helpers.
//!
//! Spec: docs/architecture/models.md

use crate::error::driver_error;
use agos_model::{
    ContentBlock, FinishReason, Message, MessageSource, ModelError, ModelInput, ModelOptions,
    ProjectedRole, Provenance, SystemSection, ToolDefinition, projected_role, render_marked_block,
    render_plugin_block, render_special_block, validate_special_message,
};
use rig_core::completion::{
    CachePoint, CompletionRequest, FinishReason as RigFinishReason, Message as RigMessage,
    ToolDefinition as RigToolDefinition, Usage,
};
use rig_core::message::{
    AssistantContent, AssistantMessage, CallId, Text, ToolCall, ToolFunction, ToolName, ToolResult,
    ToolResultContent, UserContent,
};
use serde_json::{Map, Value};

/// Convert neutral canonical [`ModelInput`] into a rig [`CompletionRequest`].
///
/// Canonical messages map one-to-one via [`projected_role`]. Static system
/// sections are rendered in order, joined with a blank line, and prepended as
/// one leading system message before all canonical messages; special blocks
/// are canonical messages projected at their history position as user content.
/// The input is never mutated. Validation failures are hard non-retryable
/// driver errors.
pub(crate) fn input_to_rig_request(input: &ModelInput) -> Result<CompletionRequest, ModelError> {
    if input.messages().is_empty() {
        return Err(driver_error(
            "model input has no messages to send to the provider",
        ));
    }

    let rendered_system = render_system_sections(input.system_sections());
    let has_system_prefix = rendered_system.is_some();
    let mut rig_messages =
        Vec::with_capacity(input.messages().len() + 2 + usize::from(has_system_prefix));
    if let Some(content) = rendered_system {
        rig_messages.push(RigMessage::System { content });
    }
    let mut seen_non_system = false;
    let mut seen_system = false;
    for message in input.messages() {
        let rig_message = message_to_rig(message)?;
        let is_system = matches!(rig_message, RigMessage::System { .. });
        if is_system && (seen_non_system || has_system_prefix || seen_system) {
            return Err(driver_error(
                "only one isolated leading canonical System message is allowed without a static system prefix; mid-history System is rejected",
            ));
        }
        if is_system {
            seen_system = true;
        } else {
            seen_non_system = true;
        }
        rig_messages.push(rig_message);
    }

    let Some(prompt) = rig_messages.pop() else {
        return Err(driver_error(
            "model input has no messages to send to the provider",
        ));
    };
    let mut request = CompletionRequest::new(prompt).messages(rig_messages);
    if has_system_prefix {
        // Provider-neutral hint: the leading static system prefix is stable
        // across requests of the same root turn and can be cached by providers
        // that honor cache markers; others may ignore it.
        request.cache_points.push(CachePoint::System);
    }

    if !input.tools().is_empty() {
        let mut tools = Vec::with_capacity(input.tools().len());
        for tool in input.tools() {
            tools.push(tool_to_rig(tool)?);
        }
        request = request.tools(tools);
    }

    request = apply_options(request, input.options())?;
    Ok(request)
}

/// Render static system sections in order. Empty sections are skipped; the
/// remaining rendered blocks are merged into one system message separated by
/// a blank line. Returns `None` when no section contributes content.
fn render_system_sections(sections: &[SystemSection]) -> Option<String> {
    let mut parts = Vec::new();
    for section in sections {
        if section.content.is_empty() {
            continue;
        }
        let rendered = render_marked_block(section.marker.as_str(), section.content.as_str());
        if !rendered.is_empty() {
            parts.push(rendered);
        }
    }
    (!parts.is_empty()).then(|| parts.join("\n\n"))
}

fn message_to_rig(message: &Message) -> Result<RigMessage, ModelError> {
    if message.content.iter().any(ContentBlock::is_special) {
        validate_special_message(message).map_err(|error| {
            driver_error(format!(
                "invalid special block in canonical history: {error}"
            ))
        })?;
    }
    match projected_role(&message.source, message.item_type) {
        ProjectedRole::Assistant => assistant_message_to_rig(message),
        ProjectedRole::System => system_message_to_rig(message),
        ProjectedRole::User => user_message_to_rig(message),
    }
}

fn system_message_to_rig(message: &Message) -> Result<RigMessage, ModelError> {
    let mut content = String::new();
    for block in &message.content {
        match block {
            ContentBlock::Text { text, .. } => content.push_str(text),
            ContentBlock::ToolCall { .. }
            | ContentBlock::ToolResult { .. }
            | ContentBlock::Special(_) => {
                return Err(driver_error(
                    "system message projection contains non-text content",
                ));
            }
        }
    }
    Ok(RigMessage::System { content })
}

fn user_message_to_rig(message: &Message) -> Result<RigMessage, ModelError> {
    let mut content = Vec::new();
    for block in &message.content {
        match block {
            ContentBlock::Text { text, .. } => content.push(UserContent::text(text.clone())),
            ContentBlock::ToolResult {
                call_id,
                content: result_content,
                is_error,
                provenance,
            } => {
                let tool_name =
                    tool_result_tool_name(&message.source, provenance).ok_or_else(|| {
                        driver_error(
                            "tool result requires a tool name in message source or provenance",
                        )
                    })?;
                let name = tool_name_from(tool_name, "tool result name must not be empty")?;
                content.push(UserContent::ToolResult(ToolResult {
                    call: CallId::from_wire(call_id.as_str()),
                    name,
                    content: vec![ToolResultContent::text(result_content.clone())],
                    is_error: *is_error,
                }));
            }
            ContentBlock::ToolCall {
                call_id,
                name,
                input,
                ..
            } => {
                let arguments = serde_json::to_value(input)
                    .map_err(|_| driver_error("tool call input is not valid JSON"))?;
                let arguments_text = serde_json::to_string(&arguments)
                    .map_err(|_| driver_error("tool call input is not valid JSON"))?;
                content.push(UserContent::text(format!(
                    "<agos_tool_call call_id=\"{}\" name=\"{}\">{}</agos_tool_call>",
                    call_id.as_str(),
                    name,
                    arguments_text
                )));
            }
            ContentBlock::Special(block) => {
                let rendered = match &block.payload {
                    agos_model::SpecialPayload::Plugin(payload) => render_plugin_block(payload),
                    _ => render_special_block(block.kind, &block.payload),
                }
                .map_err(|error| driver_error(format!("invalid special block: {error}")))?;
                content.push(UserContent::text(rendered));
            }
        }
    }
    if content.is_empty() {
        return Err(driver_error(
            "user/tool message projection has no supported content",
        ));
    }
    Ok(RigMessage::User { content })
}

fn assistant_message_to_rig(message: &Message) -> Result<RigMessage, ModelError> {
    let mut content = Vec::with_capacity(message.content.len());
    for block in &message.content {
        match block {
            ContentBlock::Text { text, .. } => {
                content.push(AssistantContent::Text(Text::new(text.clone())));
            }
            ContentBlock::ToolCall {
                call_id,
                name,
                input,
                ..
            } => {
                let tool_name = tool_name_from(name, "tool call name must not be empty")?;
                let arguments = serde_json::to_value(input)
                    .map_err(|_| driver_error("tool call input is not valid JSON"))?;
                content.push(AssistantContent::ToolCall(ToolCall::new(
                    CallId::from_wire(call_id.as_str()),
                    ToolFunction::new(tool_name, arguments),
                )));
            }
            ContentBlock::ToolResult { .. } => {
                return Err(driver_error(
                    "assistant message projection cannot contain tool result blocks",
                ));
            }
            ContentBlock::Special(_) => {
                return Err(driver_error(
                    "assistant message projection cannot contain special blocks",
                ));
            }
        }
    }
    if content.is_empty() {
        return Err(driver_error(
            "assistant message projection has no supported content",
        ));
    }
    Ok(RigMessage::Assistant(AssistantMessage::new(content)))
}

fn tool_result_tool_name<'a>(
    source: &'a MessageSource,
    provenance: &'a Provenance,
) -> Option<&'a str> {
    if let MessageSource::Tool { name } = source
        && !name.is_empty()
    {
        return Some(name);
    }
    if let Provenance::Tool { name } = provenance
        && !name.is_empty()
    {
        return Some(name);
    }
    None
}

fn tool_name_from(name: &str, error_message: &str) -> Result<ToolName, ModelError> {
    ToolName::new(name).map_err(|_| driver_error(error_message))
}

fn tool_to_rig(tool: &ToolDefinition) -> Result<RigToolDefinition, ModelError> {
    let name = tool_name_from(&tool.name, "tool definition name must not be empty")?;
    let description = tool.description.clone().unwrap_or_default();
    let parameters = match &tool.parameters {
        Value::Null => serde_json::json!({"type": "object", "properties": {}}),
        Value::Object(_) => tool.parameters.clone(),
        _ => {
            return Err(driver_error(
                "tool definition parameters must be a JSON object or null",
            ));
        }
    };
    Ok(RigToolDefinition::new(name, description, parameters))
}

fn apply_options(
    mut request: CompletionRequest,
    options: &ModelOptions,
) -> Result<CompletionRequest, ModelError> {
    let mut additional = Map::new();
    for (key, value) in options.iter() {
        match key {
            "temperature" => {
                let temperature = value
                    .as_f64()
                    .ok_or_else(|| driver_error("option temperature must be a JSON number"))?;
                request = request.temperature(temperature);
            }
            "max_tokens" => {
                let max_tokens = value.as_u64().ok_or_else(|| {
                    driver_error("option max_tokens must be a non-negative integer")
                })?;
                request = request.max_tokens(max_tokens);
            }
            other => {
                additional.insert(other.to_owned(), value.clone());
            }
        }
    }
    if !additional.is_empty() {
        request = request.additional_params(Some(Value::Object(additional)));
    }
    Ok(request)
}

/// Normalize a rig finish reason into the shared closed Agos enum.
///
/// Values outside the closed vocabulary map to [`FinishReason::Unknown`]; raw
/// provider strings never leak as wire strings.
pub(crate) fn normalize_finish_reason(reason: Option<&RigFinishReason>) -> FinishReason {
    match reason {
        Some(RigFinishReason::Stop) => FinishReason::Stop,
        Some(RigFinishReason::Length) => FinishReason::Length,
        Some(RigFinishReason::ToolCalls) => FinishReason::ToolCalls,
        Some(RigFinishReason::ContentFilter) => FinishReason::ContentFilter,
        Some(RigFinishReason::Other(raw)) if raw.eq_ignore_ascii_case("error") => {
            FinishReason::Error
        }
        Some(RigFinishReason::Other(_)) => FinishReason::Unknown,
        Some(_) | None => FinishReason::Unknown,
    }
}

/// Resolve the terminal finish reason, inferring from response output when absent.
pub(crate) fn finish_reason_for_response(
    reason: Option<&RigFinishReason>,
    has_tool_calls: bool,
    has_error: bool,
) -> FinishReason {
    if reason.is_some() {
        return normalize_finish_reason(reason);
    }
    if has_tool_calls {
        FinishReason::ToolCalls
    } else if has_error {
        FinishReason::Error
    } else {
        FinishReason::Unknown
    }
}

/// Convert rig usage counters into opaque JSON; absent counters are omitted.
pub(crate) fn usage_to_json(usage: &Usage) -> Option<Value> {
    let mut object = Map::new();
    for (key, value) in [
        ("input_tokens", usage.input_tokens),
        ("output_tokens", usage.output_tokens),
        ("total_tokens", usage.total_tokens),
        ("cached_input_tokens", usage.cached_input_tokens),
        (
            "cache_creation_input_tokens",
            usage.cache_creation_input_tokens,
        ),
        ("tool_use_prompt_tokens", usage.tool_use_prompt_tokens),
        ("reasoning_tokens", usage.reasoning_tokens),
    ] {
        if let Some(value) = value {
            object.insert(key.to_owned(), Value::from(value));
        }
    }
    (!object.is_empty()).then_some(Value::Object(object))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::{
        ItemType, MessageId, ModelOptions, ThreadId, Timestamp, ToolCallId, fingerprint,
    };
    use rig_core::completion::FinishReason as RigFinishReason;
    use serde_json::json;

    fn message_id(value: &str) -> MessageId {
        MessageId::parse(format!("msg_{value}")).expect("message id")
    }

    fn thread_id() -> ThreadId {
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id")
    }

    fn call_id(value: &str) -> ToolCallId {
        ToolCallId::parse(format!("call_{value}")).expect("tool call id")
    }

    fn message(
        id: &str,
        source: MessageSource,
        item_type: Option<ItemType>,
        content: Vec<ContentBlock>,
    ) -> Message {
        Message::from_parts(
            message_id(id),
            thread_id(),
            source,
            item_type,
            content,
            true,
            format!("dedup-{id}"),
            None,
            Timestamp::from_unix_millis(1),
        )
    }

    fn special_message(
        id: &str,
        source: MessageSource,
        provenance: Provenance,
        payload: agos_model::SpecialPayload,
    ) -> Message {
        let block = agos_model::SpecialBlock::new(payload, provenance).expect("valid special");
        Message::from_parts(
            message_id(id),
            thread_id(),
            source,
            Some(ItemType::Synthetic),
            vec![ContentBlock::special(block)],
            false,
            format!("dedup-{id}"),
            None,
            Timestamp::from_unix_millis(1),
        )
    }

    fn sample_input() -> ModelInput {
        ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a01",
                MessageSource::System,
                None,
                vec![
                    ContentBlock::text("sys-a", Provenance::System),
                    ContentBlock::text("sys-b", Provenance::System),
                ],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a02",
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::text("hello", Provenance::User)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a03",
                MessageSource::Model,
                None,
                vec![
                    ContentBlock::text(
                        "answer",
                        Provenance::Model {
                            driver: "rig".to_owned(),
                            model: "test-model".to_owned(),
                        },
                    ),
                    ContentBlock::tool_call(
                        call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b01"),
                        "lookup",
                        serde_json::from_value(json!({"q": "x"})).expect("json"),
                        Provenance::Model {
                            driver: "rig".to_owned(),
                            model: "test-model".to_owned(),
                        },
                    ),
                    ContentBlock::tool_call(
                        call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b02"),
                        "echo",
                        serde_json::from_value(json!({"n": 2})).expect("json"),
                        Provenance::Model {
                            driver: "rig".to_owned(),
                            model: "test-model".to_owned(),
                        },
                    ),
                ],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a04",
                MessageSource::Tool {
                    name: "lookup".to_owned(),
                },
                None,
                vec![ContentBlock::tool_result(
                    call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b01"),
                    "result",
                    false,
                    Provenance::Tool {
                        name: "lookup".to_owned(),
                    },
                )],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a05",
                MessageSource::System,
                Some(ItemType::Synthetic),
                vec![ContentBlock::text("synthetic-note", Provenance::System)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a06",
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::tool_call(
                    call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b03"),
                    "legacy",
                    serde_json::from_value(json!({"a": 1})).expect("json"),
                    Provenance::User,
                )],
            ),
            special_message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a07",
                MessageSource::System,
                Provenance::System,
                agos_model::SpecialPayload::ErrorContext(agos_model::ErrorContextPayload {
                    agos_code: None,
                    message: "boom".to_owned(),
                    retryable: false,
                }),
            ),
            special_message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a08",
                MessageSource::Memory,
                Provenance::Memory,
                agos_model::SpecialPayload::MemoryContext(agos_model::MemoryContextPayload {
                    body: "ctx".to_owned(),
                }),
            ),
            special_message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a09",
                MessageSource::System,
                Provenance::System,
                agos_model::SpecialPayload::TaskInstruction(agos_model::TaskInstructionPayload {
                    task_kind: agos_model::TaskInstructionKind::Recall,
                    task_version: "recall@2".to_owned(),
                    body: "do the task".to_owned(),
                }),
            ),
        ])
        .with_tools(vec![
            ToolDefinition::new("lookup", json!({"type": "object"}))
                .with_description("Look up a value"),
            ToolDefinition::new("echo", Value::Null),
        ])
        .with_options(
            ModelOptions::new()
                .with("temperature", 0.25)
                .with("max_tokens", 128)
                .with("top_p", 0.9),
        )
    }

    #[test]
    fn inv_mod_1_inv_mod_3_input_conversion_maps_roles_blocks_tools_options_and_special_blocks() {
        // INV-MOD-1, INV-MOD-3: conversion is deterministic, keyed only on
        // model-visible fields, and never mutates the canonical input.
        let input = sample_input();
        let normalized_before = input.normalized_json();
        let fingerprint_before = fingerprint(&input);

        let request = input_to_rig_request(&input).expect("conversion succeeds");
        assert_eq!(request.chat_history.len(), 9);

        match &*request.chat_history[0] {
            RigMessage::System { content } => assert_eq!(content, "sys-asys-b"),
            other => panic!("expected system message, got {other:?}"),
        }
        match &*request.chat_history[1] {
            RigMessage::User { content } => {
                assert_eq!(content.len(), 1);
                assert_eq!(content[0].as_text(), Some("hello"));
            }
            other => panic!("expected user message, got {other:?}"),
        }
        match &*request.chat_history[2] {
            RigMessage::Assistant(AssistantMessage { content, .. }) => {
                assert_eq!(content.len(), 3);
                assert!(
                    matches!(&content[0], AssistantContent::Text(text) if text.text == "answer")
                );
                let first = content[1].as_tool_call().expect("first tool call");
                assert_eq!(
                    first.id.to_string(),
                    "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b01"
                );
                assert_eq!(first.function.name.as_str(), "lookup");
                assert_eq!(first.function.arguments_value(), json!({"q": "x"}));
                let second = content[2].as_tool_call().expect("second tool call");
                assert_eq!(second.function.name.as_str(), "echo");
                assert_eq!(second.function.arguments_value(), json!({"n": 2}));
            }
            other => panic!("expected assistant message, got {other:?}"),
        }
        match &*request.chat_history[3] {
            RigMessage::User { content } => {
                let result = content[0].as_tool_result().expect("tool result");
                assert_eq!(
                    result.call.to_string(),
                    "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b01"
                );
                assert_eq!(result.name.as_str(), "lookup");
                assert!(!result.is_error);
                assert!(
                    matches!(&result.content[0], ToolResultContent::Text(text) if text.text == "result")
                );
            }
            other => panic!("expected tool result user message, got {other:?}"),
        }
        match &*request.chat_history[4] {
            RigMessage::User { content } => {
                assert_eq!(content[0].as_text(), Some("synthetic-note"));
            }
            other => panic!("expected synthetic user message, got {other:?}"),
        }
        match &*request.chat_history[5] {
            RigMessage::User { content } => {
                assert_eq!(
                    content[0].as_text(),
                    Some(
                        "<agos_tool_call call_id=\"call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b03\" name=\"legacy\">{\"a\":1}</agos_tool_call>"
                    )
                );
            }
            other => panic!("expected user message with rendered tool call, got {other:?}"),
        }
        match &*request.chat_history[6] {
            RigMessage::User { content } => {
                assert_eq!(content.len(), 1);
                assert_eq!(
                    content[0].as_text(),
                    Some(
                        "<agos_error_context>\n{\"agos_code\":null,\"message\":\"boom\",\"retryable\":false}\n</agos_error_context>"
                    )
                );
            }
            other => panic!("expected error-context user message, got {other:?}"),
        }
        match &*request.chat_history[7] {
            RigMessage::User { content } => {
                assert_eq!(content.len(), 1);
                assert_eq!(
                    content[0].as_text(),
                    Some("<agos_memory_context>\nctx\n</agos_memory_context>")
                );
            }
            other => panic!("expected memory-context user message, got {other:?}"),
        }
        match &*request.chat_history[8] {
            RigMessage::User { content } => {
                assert_eq!(content.len(), 1);
                assert_eq!(
                    content[0].as_text(),
                    Some("<agos_memory_recall>\ndo the task\n</agos_memory_recall>")
                );
            }
            other => panic!("expected task-instruction user message, got {other:?}"),
        }

        assert_eq!(request.temperature, Some(0.25));
        assert_eq!(request.max_tokens, Some(128));
        let additional = request
            .additional_params
            .as_ref()
            .expect("additional params");
        assert_eq!(additional, &json!({"top_p": 0.9}));
        assert_eq!(request.tools.len(), 2);
        assert_eq!(request.tools[0].name.as_str(), "lookup");
        assert_eq!(request.tools[0].description, "Look up a value");
        assert_eq!(request.tools[0].parameters, json!({"type": "object"}));
        assert_eq!(request.tools[1].name.as_str(), "echo");
        assert_eq!(request.tools[1].description, "");
        assert_eq!(
            request.tools[1].parameters,
            json!({"type": "object", "properties": {}})
        );

        assert_eq!(input.normalized_json(), normalized_before);
        assert_eq!(fingerprint(&input), fingerprint_before);
        let again = input_to_rig_request(&input).expect("conversion repeats");
        assert_eq!(request, again);
    }

    #[test]
    fn inv_mod_1_system_sections_render_as_ordered_merged_system_prefix() {
        // INV-MOD-1: static system sections render deterministically before
        // canonical messages in order, merged into one leading system message.
        use agos_model::SystemSection;
        let input = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a11",
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("hello", Provenance::User)],
        )])
        .with_system_sections(vec![
            SystemSection::new(Provenance::Memory, "<agos_memory_usage>", "usage rules"),
            SystemSection::new(Provenance::System, "", "plain section"),
            SystemSection::new(Provenance::System, "<empty>", ""),
        ]);
        let request = input_to_rig_request(&input).expect("conversion");
        assert_eq!(request.chat_history.len(), 2);
        match &*request.chat_history[0] {
            RigMessage::System { content } => assert_eq!(
                content,
                "<agos_memory_usage>\nusage rules\n</agos_memory_usage>\n\nplain section"
            ),
            other => panic!("expected leading merged system message, got {other:?}"),
        }
        match &*request.chat_history[1] {
            RigMessage::User { content } => assert_eq!(content[0].as_text(), Some("hello")),
            other => panic!("expected canonical user message, got {other:?}"),
        }
        assert_eq!(request.cache_points, vec![CachePoint::System]);
        let again = input_to_rig_request(&input).expect("conversion repeats");
        assert_eq!(request, again);
    }

    #[test]
    fn inv_mod_1_inv_mod_3_conversion_is_independent_of_message_ids_and_thread_ids() {
        // INV-MOD-1, INV-MOD-3: changing IDs or timestamps does not alter the
        // converted rig request.
        let first = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4c01",
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("same text", Provenance::User)],
        )]);
        let other_thread =
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4cff").expect("thread id");
        let other_message = Message::from_parts(
            message_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4c02"),
            other_thread,
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("same text", Provenance::User)],
            false,
            "other",
            Some(serde_json::from_value(json!({"ignored": true})).expect("json")),
            Timestamp::from_unix_millis(999),
        );
        let second = ModelInput::new(vec![other_message]);
        assert_eq!(first.fingerprint(), second.fingerprint());
        assert_eq!(
            input_to_rig_request(&first).expect("first"),
            input_to_rig_request(&second).expect("second")
        );
    }

    #[test]
    fn inv_mod_1_inv_mod_3_long_text_and_multiple_tool_calls_are_preserved() {
        // INV-MOD-1, INV-MOD-3: long text is not truncated and multiple tool
        // calls survive in order with their identities.
        let long = "x".repeat(12_000);
        let calls: Vec<ContentBlock> = (0..4)
            .map(|index| {
                ContentBlock::tool_call(
                    call_id(&format!(
                        "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4b{:02}",
                        50 + index
                    )),
                    format!("tool_{index}"),
                    serde_json::from_value(json!({"index": index})).expect("json"),
                    Provenance::Model {
                        driver: "rig".to_owned(),
                        model: "test-model".to_owned(),
                    },
                )
            })
            .collect();
        let input = ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4d01",
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::text(long.clone(), Provenance::User)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4d02",
                MessageSource::Model,
                None,
                calls,
            ),
        ]);
        let request = input_to_rig_request(&input).expect("conversion");
        match &*request.chat_history[0] {
            RigMessage::User { content } => assert_eq!(content[0].as_text(), Some(long.as_str())),
            other => panic!("expected user message, got {other:?}"),
        }
        match &*request.chat_history[1] {
            RigMessage::Assistant(AssistantMessage { content, .. }) => {
                assert_eq!(content.len(), 4);
                for (index, block) in content.iter().enumerate() {
                    let call = block.as_tool_call().expect("tool call");
                    assert_eq!(call.function.name.as_str(), format!("tool_{index}"));
                    assert_eq!(call.function.arguments_value(), json!({"index": index}));
                }
            }
            other => panic!("expected assistant message, got {other:?}"),
        }
    }

    #[test]
    fn conversion_rejects_invalid_inputs_as_driver_errors() {
        let empty = input_to_rig_request(&ModelInput::new(Vec::new())).expect_err("empty");
        assert_eq!(empty.kind(), agos_model::ModelErrorKind::Driver);
        assert!(!empty.retryable());
        assert_eq!(empty.agos_code(), Some("invalid_input"));

        let empty_tool = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e01",
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("hi", Provenance::User)],
        )])
        .with_tools(vec![ToolDefinition::new("", json!({}))]);
        assert_eq!(
            input_to_rig_request(&empty_tool)
                .expect_err("empty tool name")
                .kind(),
            agos_model::ModelErrorKind::Driver
        );

        let system_tool_call = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e02",
            MessageSource::System,
            None,
            vec![ContentBlock::tool_call(
                call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e99"),
                "lookup",
                serde_json::from_value(json!({})).expect("json"),
                Provenance::System,
            )],
        )]);
        assert!(input_to_rig_request(&system_tool_call).is_err());

        let assistant_tool_result = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e03",
            MessageSource::Model,
            None,
            vec![ContentBlock::tool_result(
                call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e99"),
                "result",
                false,
                Provenance::Model {
                    driver: "rig".to_owned(),
                    model: "test-model".to_owned(),
                },
            )],
        )]);
        assert!(input_to_rig_request(&assistant_tool_result).is_err());

        let empty_user = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e04",
            MessageSource::User,
            Some(ItemType::User),
            Vec::new(),
        )]);
        assert!(input_to_rig_request(&empty_user).is_err());

        let mid_system = ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e05",
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::text("hi", Provenance::User)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e06",
                MessageSource::System,
                None,
                vec![ContentBlock::text("late system", Provenance::System)],
            ),
        ]);
        assert!(input_to_rig_request(&mid_system).is_err());
        let double_leading_system = ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e07",
                MessageSource::System,
                None,
                vec![ContentBlock::text("leading system", Provenance::System)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e08",
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::text("hi", Provenance::User)],
            ),
        ])
        .with_system_section(SystemSection::new(Provenance::System, "<static>", "static"));
        assert!(input_to_rig_request(&double_leading_system).is_err());
        let double_unprefixed_system = ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e09",
                MessageSource::System,
                None,
                vec![ContentBlock::text("first system", Provenance::System)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e0a",
                MessageSource::System,
                None,
                vec![ContentBlock::text("second system", Provenance::System)],
            ),
        ]);
        assert!(input_to_rig_request(&double_unprefixed_system).is_err());

        let missing_tool_name = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e05",
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::tool_result(
                call_id("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e99"),
                "result",
                false,
                Provenance::System,
            )],
        )]);
        assert!(input_to_rig_request(&missing_tool_name).is_err());

        let bad_schema = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4e06",
            MessageSource::User,
            Some(ItemType::User),
            vec![ContentBlock::text("hi", Provenance::User)],
        )])
        .with_tools(vec![ToolDefinition::new("t", json!("not-a-schema"))]);
        assert!(input_to_rig_request(&bad_schema).is_err());
    }

    #[test]
    fn conversion_validates_supported_model_options() {
        let base = || {
            ModelInput::new(vec![message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4f01",
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::text("hi", Provenance::User)],
            )])
        };

        let bad_temperature = base().with_options(ModelOptions::new().with("temperature", "hot"));
        let error = input_to_rig_request(&bad_temperature).expect_err("bad temperature");
        assert_eq!(error.kind(), agos_model::ModelErrorKind::Driver);
        assert_eq!(error.agos_code(), Some("invalid_input"));

        let negative_tokens = base().with_options(ModelOptions::new().with("max_tokens", -1));
        assert!(input_to_rig_request(&negative_tokens).is_err());

        let fractional_tokens = base().with_options(ModelOptions::new().with("max_tokens", 1.5));
        assert!(input_to_rig_request(&fractional_tokens).is_err());
    }

    #[test]
    fn finish_reason_mapping_is_closed_and_unknown_is_fallback() {
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::Stop)),
            FinishReason::Stop
        );
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::Length)),
            FinishReason::Length
        );
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::ToolCalls)),
            FinishReason::ToolCalls
        );
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::ContentFilter)),
            FinishReason::ContentFilter
        );
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::Other("error".to_owned()))),
            FinishReason::Error
        );
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::Other("ERROR".to_owned()))),
            FinishReason::Error
        );
        assert_eq!(
            normalize_finish_reason(Some(&RigFinishReason::Other("vendor_custom".to_owned()))),
            FinishReason::Unknown
        );
        assert_eq!(normalize_finish_reason(None), FinishReason::Unknown);

        assert_eq!(
            finish_reason_for_response(None, true, false),
            FinishReason::ToolCalls
        );
        assert_eq!(
            finish_reason_for_response(None, false, true),
            FinishReason::Error
        );
        assert_eq!(
            finish_reason_for_response(None, false, false),
            FinishReason::Unknown
        );
        assert_eq!(
            finish_reason_for_response(Some(&RigFinishReason::Stop), true, false),
            FinishReason::Stop
        );
    }

    #[test]
    fn usage_json_includes_reported_counters_only() {
        let usage = Usage::new()
            .input_tokens(3)
            .output_tokens(2)
            .total_tokens(5)
            .cached_input_tokens(1)
            .cache_creation_input_tokens(0)
            .tool_use_prompt_tokens(0)
            .reasoning_tokens(1);
        assert_eq!(
            usage_to_json(&usage),
            Some(json!({
                "input_tokens": 3,
                "output_tokens": 2,
                "total_tokens": 5,
                "cached_input_tokens": 1,
                "cache_creation_input_tokens": 0,
                "tool_use_prompt_tokens": 0,
                "reasoning_tokens": 1,
            }))
        );
        assert_eq!(usage_to_json(&Usage::default()), None);
    }
}
