//! Neutral `ModelInput` ↔ rig completion request/event/usage mapping.
//!
//! Spec: docs/architecture/models.md

use agos_model::{
    ContentBlock, FinishReason, Message, MessageSource, ModelError, ModelEvent, ModelInput,
    ProjectedRole, Provenance, ToolCallDelta, projected_role,
};
use rig_core::completion::message::{
    AssistantContent, AssistantMessage, CallId, Reasoning, Text, ToolCall, ToolFunction, ToolName,
    ToolResult, ToolResultContent, UserContent,
};
use rig_core::completion::{
    CompletionRequest, CompletionResponse, FinishReason as RigFinishReason, Message as RigMessage,
    ToolDefinition as RigToolDefinition, Usage,
};
use rig_core::serde_json::{self, Map, Value};
use rig_core::streaming::{Item, PartKind, StreamEvent as RigStreamEvent};
use std::collections::BTreeMap;

/// Convert neutral canonical `ModelInput` into a rig `CompletionRequest`.
///
/// The conversion uses [`ModelInput::projected_messages`] so annotations such
/// as error context and tool-unavailable tail notes are rendered by pure
/// projection helpers before provider mapping. Canonical input is never mutated.
///
/// Validation failures are hard non-retryable driver errors.
pub(crate) fn input_to_rig_request(input: &ModelInput) -> Result<CompletionRequest, ModelError> {
    let projected = input.projected_messages();
    if projected.is_empty() {
        return Err(ModelError::driver(
            "model input has no messages to send to the provider",
        ));
    }
    let mut rig_messages = Vec::with_capacity(projected.len());
    for message in &projected {
        rig_messages.push(message_to_rig(message)?);
    }
    let prompt = rig_messages
        .pop()
        .expect("non-empty projected messages checked above");
    let mut request = CompletionRequest::new(prompt).messages(rig_messages);

    let mut tools = Vec::with_capacity(input.tools().len());
    for tool in input.tools() {
        let name = ToolName::new(tool.name())
            .map_err(|_| ModelError::driver("tool definition name must not be empty"))?;
        tools.push(RigToolDefinition::new(
            name,
            tool.description().unwrap_or_default(),
            tool.parameters().clone(),
        ));
    }
    if !tools.is_empty() {
        request = request.tools(tools);
    }

    let mut additional = Map::new();
    for (key, value) in input.options().iter() {
        match key {
            "temperature" => {
                let temperature = value.as_f64().ok_or_else(|| {
                    ModelError::driver("option temperature must be a JSON number")
                })?;
                request = request.temperature(temperature);
            }
            "max_tokens" => {
                let max_tokens = value.as_u64().ok_or_else(|| {
                    ModelError::driver("option max_tokens must be a non-negative integer")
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

fn message_to_rig(message: &Message) -> Result<RigMessage, ModelError> {
    match projected_role(message) {
        ProjectedRole::Assistant => return assistant_message_to_rig(message),
        ProjectedRole::System => {
            let mut text = String::new();
            for block in message.content() {
                match block {
                    ContentBlock::Text { text: part, .. } => text.push_str(part),
                    ContentBlock::ToolCall { .. } | ContentBlock::ToolResult { .. } => {
                        return Err(ModelError::driver(
                            "system message projection contains non-text content",
                        ));
                    }
                    _ => {}
                }
            }
            return Ok(RigMessage::System { content: text });
        }
        ProjectedRole::User => {}
    }

    let mut content = Vec::new();
    for block in message.content() {
        match block {
            ContentBlock::Text { text, .. } => {
                content.push(UserContent::text(text.clone()));
            }
            ContentBlock::ToolResult {
                call_id,
                content: result_content,
                is_error,
                provenance,
            } => {
                let tool_name = tool_result_tool_name(message, provenance)?;
                let name = ToolName::new(tool_name)
                    .map_err(|_| ModelError::driver("tool result name must not be empty"))?;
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
                let tool_name = ToolName::new(name.clone())
                    .map_err(|_| ModelError::driver("tool call name must not be empty"))?;
                let arguments = serde_json::from_str::<Value>(input)
                    .unwrap_or_else(|_| Value::String(input.clone()));
                content.push(UserContent::text(format!(
                    "<agos_tool_call call_id=\"{}\" name=\"{}\">{}</agos_tool_call>",
                    call_id.as_str(),
                    tool_name.as_str(),
                    arguments
                )));
            }
            _ => {}
        }
    }
    if content.is_empty() {
        return Err(ModelError::driver(
            "user/tool message projection has no supported content",
        ));
    }
    Ok(RigMessage::User { content })
}

fn assistant_message_to_rig(message: &Message) -> Result<RigMessage, ModelError> {
    let mut content = Vec::with_capacity(message.content().len());
    for block in message.content() {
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
                let tool_name = ToolName::new(name.clone())
                    .map_err(|_| ModelError::driver("tool call name must not be empty"))?;
                let arguments = serde_json::from_str::<Value>(input)
                    .unwrap_or_else(|_| Value::String(input.clone()));
                content.push(AssistantContent::ToolCall(ToolCall::new(
                    CallId::from_wire(call_id.as_str()),
                    ToolFunction::new(tool_name, arguments),
                )));
            }
            ContentBlock::ToolResult { .. } => {
                return Err(ModelError::driver(
                    "assistant message projection cannot contain tool result blocks",
                ));
            }
            _ => {}
        }
    }
    if content.is_empty() {
        return Err(ModelError::driver(
            "assistant message projection has no supported content",
        ));
    }
    Ok(RigMessage::Assistant(AssistantMessage::new(content)))
}

fn tool_result_tool_name(message: &Message, provenance: &Provenance) -> Result<String, ModelError> {
    if let MessageSource::Tool { name } = message.source() {
        return Ok(name.clone());
    }
    if let Provenance::Tool { name } = provenance {
        return Ok(name.clone());
    }
    Err(ModelError::driver(
        "tool result projection requires a tool name in source or provenance",
    ))
}

/// Per-part streaming state used to normalize rig `StreamEvent` values.
#[derive(Debug, Default)]
struct PartState {
    name: Option<String>,
    name_emitted: bool,
    arguments_emitted: bool,
    text_emitted: bool,
    reasoning_emitted: bool,
    call_id_emitted: bool,
}

/// Deterministic rig `StreamEvent` → neutral [`ModelEvent`] normalizer.
#[derive(Debug, Default)]
pub(crate) struct RigStreamNormalizer {
    parts: BTreeMap<usize, PartState>,
    tool_ordinals: BTreeMap<usize, u32>,
    next_tool_ordinal: u32,
}

impl RigStreamNormalizer {
    /// Create a fresh normalizer for one stream.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn tool_call_ordinal(&mut self, part_index: usize) -> u32 {
        if let Some(ordinal) = self.tool_ordinals.get(&part_index) {
            return *ordinal;
        }
        let ordinal = self.next_tool_ordinal;
        self.next_tool_ordinal = self.next_tool_ordinal.saturating_add(1);
        self.tool_ordinals.insert(part_index, ordinal);
        ordinal
    }

    /// Absorb one rig stream event and return the normalized events it emits.
    pub(crate) fn absorb(&mut self, event: RigStreamEvent) -> Vec<ModelEvent> {
        match event {
            RigStreamEvent::Start { part, kind, name } => {
                if kind == PartKind::ToolCall {
                    self.tool_call_ordinal(part.index());
                }
                let state = self.parts.entry(part.index()).or_default();
                if kind == PartKind::ToolCall {
                    state.name = name.map(|name| name.as_str().to_owned());
                }
                Vec::new()
            }
            RigStreamEvent::Text { part, text } => {
                if text.is_empty() {
                    return Vec::new();
                }
                if let Some(state) = self.parts.get_mut(&part.index()) {
                    state.text_emitted = true;
                }
                vec![ModelEvent::TextDelta { delta: text }]
            }
            RigStreamEvent::Reasoning { part, text } => {
                if text.is_empty() {
                    return Vec::new();
                }
                if let Some(state) = self.parts.get_mut(&part.index()) {
                    state.reasoning_emitted = true;
                }
                vec![ModelEvent::ReasoningDelta { delta: text }]
            }
            RigStreamEvent::Arguments { part, json } => {
                let ordinal = self.tool_call_ordinal(part.index());
                let state = self.parts.entry(part.index()).or_default();
                let name = if state.name_emitted {
                    None
                } else {
                    state.name_emitted = true;
                    state.name.take()
                };
                state.arguments_emitted = true;
                let mut delta = ToolCallDelta::new(ordinal, json);
                if let Some(name) = name {
                    delta = delta.with_name(name);
                }
                vec![ModelEvent::ToolCallDelta(delta)]
            }
            RigStreamEvent::End { part, content } => self.finish_part(part.index(), content),
        }
    }

    fn finish_part(&mut self, index: usize, content: AssistantContent) -> Vec<ModelEvent> {
        let state = self.parts.remove(&index).unwrap_or_default();
        match content {
            AssistantContent::Text(text) => {
                if text.text.is_empty() || state.text_emitted {
                    Vec::new()
                } else {
                    vec![ModelEvent::TextDelta { delta: text.text }]
                }
            }
            AssistantContent::Reasoning(Reasoning { text, .. }) => {
                if text.is_empty() || state.reasoning_emitted {
                    Vec::new()
                } else {
                    vec![ModelEvent::ReasoningDelta { delta: text }]
                }
            }
            AssistantContent::ToolCall(call) => {
                let ordinal = self.tool_call_ordinal(index);
                let mut delta = ToolCallDelta::new(ordinal, String::new());
                if !state.arguments_emitted {
                    let arguments = call.function.raw_arguments();
                    delta.arguments_delta = arguments;
                }
                if !state.name_emitted {
                    delta.name = Some(call.function.name.as_str().to_owned());
                }
                if !state.call_id_emitted {
                    delta.call_id = call
                        .id
                        .provider()
                        .map(|provider_id| provider_id.as_str().to_owned());
                }
                vec![ModelEvent::ToolCallDelta(delta)]
            }
            _ => Vec::new(),
        }
    }
}

/// Normalize a rig finish reason into the shared closed Agos enum.
///
/// Values outside the closed vocabulary map to [`FinishReason::Unknown`];
/// raw provider strings never leak as wire strings (INV-MODEL-4).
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
        Some(_) => FinishReason::Unknown,
        None => FinishReason::Unknown,
    }
}

/// Normalize a complete rig response finish reason.
pub(crate) fn normalize_response_finish_reason(response: &CompletionResponse) -> FinishReason {
    if let Some(reason) = response.finish_reason() {
        return normalize_finish_reason(Some(&reason));
    }
    if response.tool_calls().next().is_some() {
        FinishReason::ToolCalls
    } else if response.error.is_some() {
        FinishReason::Error
    } else {
        FinishReason::Unknown
    }
}

/// Convert rig usage counters into opaque JSON; absent counters are omitted.
pub(crate) fn usage_to_json(usage: &Usage) -> Option<Value> {
    let mut object = Map::new();
    if let Some(value) = usage.input_tokens {
        object.insert("input_tokens".to_owned(), Value::from(value));
    }
    if let Some(value) = usage.output_tokens {
        object.insert("output_tokens".to_owned(), Value::from(value));
    }
    if let Some(value) = usage.total_tokens {
        object.insert("total_tokens".to_owned(), Value::from(value));
    }
    if let Some(value) = usage.cached_input_tokens {
        object.insert("cached_input_tokens".to_owned(), Value::from(value));
    }
    if let Some(value) = usage.cache_creation_input_tokens {
        object.insert("cache_creation_input_tokens".to_owned(), Value::from(value));
    }
    if let Some(value) = usage.tool_use_prompt_tokens {
        object.insert("tool_use_prompt_tokens".to_owned(), Value::from(value));
    }
    if let Some(value) = usage.reasoning_tokens {
        object.insert("reasoning_tokens".to_owned(), Value::from(value));
    }
    (!object.is_empty()).then_some(Value::Object(object))
}

/// Metadata extracted from a rig stream end for neutral completion normalization.
#[derive(Debug, Clone)]
pub(crate) struct CompletionMeta {
    /// Reported rig finish reason, when any.
    pub(crate) finish_reason: Option<RigFinishReason>,
    /// Token usage counters.
    pub(crate) usage: Usage,
    /// Whether any tool call was present in the folded response.
    pub(crate) has_tool_calls: bool,
    /// Provider error field on the folded response, when any.
    pub(crate) response_error: Option<String>,
}

impl CompletionMeta {
    /// Extract normalized metadata from a rig completion response.
    pub(crate) fn from_response(response: CompletionResponse) -> Self {
        let finish_reason = response.finish_reason();
        let inferred_finish = if finish_reason.is_some() {
            FinishReason::Unknown
        } else {
            normalize_response_finish_reason(&response)
        };
        let finish_reason = match finish_reason {
            Some(reason) => Some(reason),
            None if inferred_finish == FinishReason::ToolCalls => Some(RigFinishReason::ToolCalls),
            None => None,
        };
        let has_tool_calls = response.tool_calls().next().is_some();
        let response_error = response.error.clone();
        let usage = response.usage;
        Self {
            finish_reason,
            usage,
            has_tool_calls,
            response_error,
        }
    }

    /// Normalize this metadata into the terminal neutral event.
    pub(crate) fn into_completed_event(self) -> ModelEvent {
        let finish_reason = if self.finish_reason.is_some() {
            normalize_finish_reason(self.finish_reason.as_ref())
        } else if self.has_tool_calls {
            FinishReason::ToolCalls
        } else if self.response_error.is_some() {
            FinishReason::Error
        } else {
            FinishReason::Unknown
        };
        ModelEvent::Completed {
            finish_reason,
            usage: usage_to_json(&self.usage),
        }
    }
}

/// Normalize one rig stream item into zero or more neutral events.
pub(crate) fn normalize_stream_item(
    normalizer: &mut RigStreamNormalizer,
    item: Item<RigStreamEvent>,
) -> Vec<ModelEvent> {
    match item {
        Item::Event(event) => normalizer.absorb(event),
        Item::Unknown(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::{
        MessageId, ModelAnnotation, ModelOptions, SyntheticMarker, ThreadId, Timestamp, ToolCallId,
        ToolDefinition, render_error_context,
    };
    use rig_core::completion::message::{
        AssistantContent, AssistantMessage, Message as RigMessage, ToolResultContent, UserContent,
    };
    use rig_core::completion::{FinishReason as RigFinishReason, Usage};
    use rig_core::serde_json::json;
    use rig_core::streaming::{Item, Part, PartKind, StreamEvent};

    fn message(id: &str, source: MessageSource, blocks: Vec<ContentBlock>) -> Message {
        Message::new(
            MessageId::parse(format!("msg_{id}")).expect("message id"),
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id"),
            source,
            blocks,
            true,
            format!("dedup-{id}"),
            Timestamp::from_unix_millis(1),
        )
    }

    #[test]
    fn inv_model_2_inv_model_3_input_conversion_uses_projection_helpers_and_neutral_schema() {
        // INV-MODEL-2, INV-MODEL-3, INV-REPO-4: conversion uses pure
        // projection helpers; error context and tool-unavailable annotations
        // render without mutating canonical input, and tools/options map to rig
        // request fields deterministically.
        let user_id = MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("id");
        let call_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call");
        let input = ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
                MessageSource::User,
                vec![ContentBlock::text("second", Provenance::User)],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
                MessageSource::Model,
                vec![
                    ContentBlock::text(
                        "thinking",
                        Provenance::Model {
                            driver: "mock".to_owned(),
                            model: "mock".to_owned(),
                        },
                    ),
                    ContentBlock::tool_call(
                        call_id.clone(),
                        "lookup",
                        "{\"q\":\"x\"}",
                        Provenance::Model {
                            driver: "mock".to_owned(),
                            model: "mock".to_owned(),
                        },
                    ),
                ],
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
                MessageSource::Tool {
                    name: "lookup".to_owned(),
                },
                vec![ContentBlock::tool_result(
                    call_id,
                    "result",
                    false,
                    Provenance::Tool {
                        name: "lookup".to_owned(),
                    },
                )],
            ),
        ])
        .with_tools(vec![
            ToolDefinition::new("lookup", json!({"type": "object"}))
                .with_description("Look up a value"),
        ])
        .with_options(
            ModelOptions::new()
                .with("temperature", 0.25)
                .with("max_tokens", 128)
                .with("top_p", 0.9),
        )
        .with_annotations(vec![
            ModelAnnotation::error_context(user_id, "bad_request", "boom"),
            ModelAnnotation::tool_unavailable(["old_tool"]),
        ]);
        let request = input_to_rig_request(&input).expect("conversion");
        assert_eq!(request.chat_history.len(), 4);
        let user_text: String = match &*request.chat_history[0] {
            RigMessage::User { content } => content
                .iter()
                .filter_map(|item| item.as_text())
                .collect::<Vec<_>>()
                .join("\n"),
            other => panic!("expected user message, got {other:?}"),
        };
        assert!(user_text.contains(&render_error_context("bad_request", "boom")));
        assert!(matches!(&*request.chat_history[1], RigMessage::Assistant(
            AssistantMessage { content, .. }
        ) if matches!(content[0], AssistantContent::Text(_))
            && matches!(content[1], AssistantContent::ToolCall(_))));
        let tool_result = match &*request.chat_history[2] {
            RigMessage::User { content } => content
                .iter()
                .find_map(UserContent::as_tool_result)
                .expect("tool result"),
            other => panic!("expected tool result user message, got {other:?}"),
        };
        assert_eq!(tool_result.name.as_str(), "lookup");
        assert_eq!(
            tool_result.call.to_string(),
            "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d"
        );
        assert!(matches!(
            &tool_result.content[0],
            ToolResultContent::Text(_)
        ));
        assert!(
            matches!(&*request.chat_history[3], RigMessage::System { content }
            if content.contains("<agos_tool_unavailable>") && content.contains("old_tool"))
        );

        assert_eq!(request.temperature, Some(0.25));
        assert_eq!(request.max_tokens, Some(128));
        let additional = request
            .additional_params
            .as_ref()
            .expect("additional params");
        assert_eq!(additional["top_p"], json!(0.9));
        assert_eq!(request.tools.len(), 1);
        let tool = &request.tools[0];
        assert_eq!(tool.name.as_str(), "lookup");
        assert_eq!(tool.description, "Look up a value");
        assert_eq!(tool.parameters, json!({"type": "object"}));

        assert_eq!(input.messages()[0].content().len(), 1);
        assert_eq!(input.messages().len(), 3);
        let error = input_to_rig_request(&ModelInput::new(Vec::new())).expect_err("empty input");
        assert_eq!(error.kind(), agos_model::ModelErrorKind::Driver);
        assert!(!error.retryable());
    }

    #[test]
    fn inv_model_2_model_4_stream_events_normalize_text_reasoning_tool_calls_and_usage() {
        // INV-MODEL-2, INV-MODEL-4: rig streaming parts normalize
        // deterministically in order; tool call identity/name/arguments
        // accumulate into deltas; unknown items are ignored.
        let mut normalizer = RigStreamNormalizer::new();
        let tool_name = rig_core::completion::message::ToolName::new("echo").expect("name");
        let events = [
            StreamEvent::Start {
                part: Part::new(0),
                kind: PartKind::Reasoning,
                name: None,
            },
            StreamEvent::Reasoning {
                part: Part::new(0),
                text: "think".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(0),
                content: AssistantContent::reasoning("think"),
            },
            StreamEvent::Start {
                part: Part::new(1),
                kind: PartKind::Text,
                name: None,
            },
            StreamEvent::Text {
                part: Part::new(1),
                text: "hel".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(1),
                content: AssistantContent::text("hel"),
            },
            StreamEvent::Start {
                part: Part::new(2),
                kind: PartKind::ToolCall,
                name: Some(tool_name.clone()),
            },
            StreamEvent::Arguments {
                part: Part::new(2),
                json: "{\"x\":".to_owned(),
            },
            StreamEvent::Arguments {
                part: Part::new(2),
                json: "1}".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(2),
                content: AssistantContent::tool_call("call_1", tool_name, json!({"x": 1})),
            },
        ];
        let mut normalized = Vec::new();
        for event in events {
            normalized.extend(normalize_stream_item(&mut normalizer, Item::Event(event)));
        }
        assert!(
            normalize_stream_item(
                &mut normalizer,
                Item::Unknown(json!({"ignored": true}).into())
            )
            .is_empty()
        );
        assert_eq!(
            normalized,
            vec![
                ModelEvent::ReasoningDelta {
                    delta: "think".to_owned()
                },
                ModelEvent::TextDelta {
                    delta: "hel".to_owned()
                },
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: None,
                    name: Some("echo".to_owned()),
                    arguments_delta: "{\"x\":".to_owned(),
                }),
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: None,
                    name: None,
                    arguments_delta: "1}".to_owned(),
                }),
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: Some("call_1".to_owned()),
                    name: None,
                    arguments_delta: String::new(),
                }),
            ]
        );
        let usage = Usage::new()
            .input_tokens(3)
            .output_tokens(2)
            .reasoning_tokens(1);
        assert_eq!(
            usage_to_json(&usage),
            Some(json!({"input_tokens": 3, "output_tokens": 2, "reasoning_tokens": 1}))
        );
        assert_eq!(usage_to_json(&Usage::default()), None);
    }

    #[test]
    fn inv_model_2_inv_model_3_system_source_synthetic_annotation_maps_to_user_message() {
        // INV-MODEL-2, INV-MODEL-3: Synthetic annotation with System source and
        // System provenance keeps marker/provenance and converts to a rig user
        // message (never a rig system message), matching its user projected role.
        let user_id =
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("message id");
        let input = ModelInput::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            MessageSource::User,
            vec![ContentBlock::text("hello", Provenance::User)],
        )])
        .with_annotation(ModelAnnotation::synthetic(
            user_id,
            MessageSource::System,
            Provenance::System,
            SyntheticMarker::Restart,
            "resume",
        ));
        let request = input_to_rig_request(&input).expect("conversion");
        assert_eq!(request.chat_history.len(), 2);
        assert!(matches!(&*request.chat_history[0], RigMessage::User { .. }));
        match &*request.chat_history[1] {
            RigMessage::User { content } => {
                let text: String = content.iter().filter_map(|item| item.as_text()).collect();
                assert_eq!(text, "<agos_restart>resume</agos_restart>");
            }
            other => panic!("synthetic projected message must be user role, got {other:?}"),
        }
        let normalized = input.normalized_json();
        assert_eq!(normalized["messages"][1]["item_type"], json!("synthetic"));
        assert_eq!(normalized["messages"][1]["role"], json!("user"));
    }

    #[test]
    fn inv_model_2_tool_call_delta_indices_are_zero_based_ordinals_with_text_and_multiple_calls() {
        // INV-MODEL-2: ToolCallDelta.index is a zero-based tool-call ordinal
        // assigned by PartKind::ToolCall appearance order, shared across
        // Arguments and End even when text/reasoning parts precede or separate
        // multiple tool calls.
        let mut normalizer = RigStreamNormalizer::new();
        let first_name = rig_core::completion::message::ToolName::new("echo").expect("name");
        let second_name = rig_core::completion::message::ToolName::new("lookup").expect("name");
        let events = [
            StreamEvent::Start {
                part: Part::new(0),
                kind: PartKind::Text,
                name: None,
            },
            StreamEvent::Text {
                part: Part::new(0),
                text: "before".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(0),
                content: AssistantContent::text("before"),
            },
            StreamEvent::Start {
                part: Part::new(1),
                kind: PartKind::ToolCall,
                name: Some(first_name.clone()),
            },
            StreamEvent::Arguments {
                part: Part::new(1),
                json: "{\"a\":".to_owned(),
            },
            StreamEvent::Arguments {
                part: Part::new(1),
                json: "1}".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(1),
                content: AssistantContent::tool_call("call_1", first_name, json!({"a": 1})),
            },
            StreamEvent::Start {
                part: Part::new(2),
                kind: PartKind::Reasoning,
                name: None,
            },
            StreamEvent::Reasoning {
                part: Part::new(2),
                text: "between".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(2),
                content: AssistantContent::reasoning("between"),
            },
            StreamEvent::Start {
                part: Part::new(3),
                kind: PartKind::ToolCall,
                name: Some(second_name.clone()),
            },
            StreamEvent::Arguments {
                part: Part::new(3),
                json: "{}".to_owned(),
            },
            StreamEvent::End {
                part: Part::new(3),
                content: AssistantContent::tool_call("call_2", second_name, json!({})),
            },
        ];
        let mut deltas = Vec::new();
        for event in events {
            for normalized in normalize_stream_item(&mut normalizer, Item::Event(event)) {
                if let ModelEvent::ToolCallDelta(delta) = normalized {
                    deltas.push((
                        delta.index,
                        delta.call_id,
                        delta.name,
                        delta.arguments_delta,
                    ));
                }
            }
        }
        assert_eq!(
            deltas,
            vec![
                (0, None, Some("echo".to_owned()), "{\"a\":".to_owned()),
                (0, None, None, "1}".to_owned()),
                (0, Some("call_1".to_owned()), None, String::new()),
                (1, None, Some("lookup".to_owned()), "{}".to_owned()),
                (1, Some("call_2".to_owned()), None, String::new()),
            ]
        );
    }

    #[test]
    fn inv_model_4_finish_reasons_normalize_closed_and_unknown_values_never_leak() {
        // INV-MODEL-4: provider finish reasons map into the closed six-variant
        // Agos enum; unknown raw strings map to Unknown and never leak.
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
            normalize_finish_reason(Some(&RigFinishReason::Other("vendor_custom".to_owned()))),
            FinishReason::Unknown
        );
        assert_eq!(normalize_finish_reason(None), FinishReason::Unknown);
    }
}
