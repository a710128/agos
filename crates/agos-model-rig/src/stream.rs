//! Pull-based neutral stream over rig completion streaming with cancellation.
//!
//! Spec: docs/architecture/models.md

use crate::error::{cancelled_error, map_provider_error, timeout_error};
use crate::mapping::{finish_reason_for_response, usage_to_json};
use agos_model::{CancellationToken, ModelError, ModelEvent, ModelStream, ToolCallDelta};
use futures::StreamExt;
use futures::future::BoxFuture;
use rig_core::completion::{CompletionResponse, FinishReason as RigFinishReason, Usage};
use rig_core::error::ProviderError;
use rig_core::message::AssistantContent;
use rig_core::operation::Completion;
use rig_core::streaming::{Item, PartKind, StreamEvent as RigStreamEvent, Streamed};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

/// Stream returned for an input whose cancellation token was already cancelled.
pub(crate) struct PreCancelledStream {
    emitted: bool,
}

impl PreCancelledStream {
    pub(crate) fn new() -> Self {
        Self { emitted: false }
    }
}

impl ModelStream for PreCancelledStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if self.emitted {
            return None;
        }
        self.emitted = true;
        Some(ModelEvent::Error(cancelled_error()))
    }
}

#[cfg(test)]
pub(crate) type BoxedItemStream =
    Box<dyn futures::Stream<Item = Result<Item<RigStreamEvent>, ProviderError>> + Unpin + Send>;

#[cfg(test)]
pub(crate) struct FakeSource {
    pub(crate) items: BoxedItemStream,
    pub(crate) finish: Result<StreamFinish, Box<ProviderError>>,
}

/// Final response metadata folded by rig for a streamed completion.
#[derive(Debug, Clone)]
pub(crate) struct CompletionMeta {
    finish_reason: Option<RigFinishReason>,
    usage: Usage,
    has_tool_calls: bool,
    response_error: bool,
}

impl CompletionMeta {
    fn from_response(response: CompletionResponse) -> Self {
        let finish_reason = response.finish_reason();
        let has_tool_calls = response.tool_calls().next().is_some();
        let response_error = response.error.is_some();
        let usage = response.usage;
        Self {
            finish_reason,
            usage,
            has_tool_calls,
            response_error,
        }
    }

    fn into_completed_event(self) -> ModelEvent {
        let finish_reason = finish_reason_for_response(
            self.finish_reason.as_ref(),
            self.has_tool_calls,
            self.response_error,
        );
        ModelEvent::Completed {
            finish_reason,
            usage: usage_to_json(&self.usage),
        }
    }
}

pub(crate) enum StreamFinish {
    Streamed(Box<CompletionMeta>),
    Response(Box<CompletionResponse>),
}

impl StreamFinish {
    fn into_events(self) -> Vec<ModelEvent> {
        match self {
            Self::Streamed(meta) => vec![(*meta).into_completed_event()],
            Self::Response(response) => response_to_events(*response),
        }
    }
}

pub(crate) enum StreamSource {
    Rig(Box<Streamed<Completion>>),
    Unary(BoxFuture<'static, Result<CompletionResponse, ProviderError>>),
    #[cfg(test)]
    Fake(Box<FakeSource>),
}

impl StreamSource {
    pub(crate) fn rig(stream: Streamed<Completion>) -> Self {
        Self::Rig(Box::new(stream))
    }

    pub(crate) fn unary(
        future: BoxFuture<'static, Result<CompletionResponse, ProviderError>>,
    ) -> Self {
        Self::Unary(future)
    }

    async fn next_item(&mut self) -> Option<Result<Item<RigStreamEvent>, ProviderError>> {
        match self {
            Self::Rig(stream) => stream.next().await,
            Self::Unary(_) => None,
            #[cfg(test)]
            Self::Fake(fake) => fake.items.next().await,
        }
    }

    async fn finish(self) -> Result<StreamFinish, Box<ProviderError>> {
        match self {
            Self::Rig(stream) => stream
                .finish()
                .await
                .map(|response| {
                    StreamFinish::Streamed(Box::new(CompletionMeta::from_response(response)))
                })
                .map_err(Box::new),
            Self::Unary(future) => future
                .await
                .map(|response| StreamFinish::Response(Box::new(response)))
                .map_err(Box::new),
            #[cfg(test)]
            Self::Fake(fake) => fake.finish,
        }
    }
}

#[derive(Debug, Default)]
struct PartState {
    tool_name: Option<String>,
    name_emitted: bool,
    arguments_emitted: bool,
    text_emitted: bool,
    reasoning_emitted: bool,
}

/// Deterministic rig `StreamEvent` to neutral [`ModelEvent`] normalizer.
#[derive(Debug, Default)]
pub(crate) struct RigStreamNormalizer {
    parts: BTreeMap<usize, PartState>,
    tool_ordinals: BTreeMap<usize, u32>,
    next_tool_ordinal: u32,
}

impl RigStreamNormalizer {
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

    pub(crate) fn absorb(&mut self, event: RigStreamEvent) -> Vec<ModelEvent> {
        match event {
            RigStreamEvent::Start { part, kind, name } => {
                if kind == PartKind::ToolCall {
                    self.tool_call_ordinal(part.index());
                }
                let state = self.parts.entry(part.index()).or_default();
                if kind == PartKind::ToolCall {
                    state.tool_name = name.map(|name| name.as_str().to_owned());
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
                if json.is_empty() {
                    return Vec::new();
                }
                let ordinal = self.tool_call_ordinal(part.index());
                let state = self.parts.entry(part.index()).or_default();
                let name = if state.name_emitted {
                    None
                } else {
                    state.name_emitted = true;
                    state.tool_name.take()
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
            AssistantContent::Reasoning(reasoning) => {
                if reasoning.text.is_empty() || state.reasoning_emitted {
                    Vec::new()
                } else {
                    vec![ModelEvent::ReasoningDelta {
                        delta: reasoning.text,
                    }]
                }
            }
            AssistantContent::ToolCall(call) => {
                let ordinal = self.tool_call_ordinal(index);
                let mut delta = ToolCallDelta::new(ordinal, String::new());
                if !state.arguments_emitted {
                    let raw = call.function.raw_arguments();
                    if !raw.is_empty() {
                        delta.arguments_delta = raw;
                    }
                }
                if !state.name_emitted {
                    delta.name = Some(call.function.name.as_str().to_owned());
                }
                if let Some(provider_id) = call.id.provider() {
                    delta.call_id = Some(provider_id.as_str().to_owned());
                }
                if delta.name.is_none()
                    && delta.call_id.is_none()
                    && delta.arguments_delta.is_empty()
                {
                    Vec::new()
                } else {
                    vec![ModelEvent::ToolCallDelta(delta)]
                }
            }
            _ => Vec::new(),
        }
    }
}

fn normalize_stream_item(
    normalizer: &mut RigStreamNormalizer,
    item: Item<RigStreamEvent>,
) -> Vec<ModelEvent> {
    match item {
        Item::Event(event) => normalizer.absorb(event),
        Item::Unknown(_) => Vec::new(),
    }
}

fn response_to_events(response: CompletionResponse) -> Vec<ModelEvent> {
    let finish_reason = response.finish_reason();
    let has_tool_calls = response.tool_calls().next().is_some();
    let has_error = response.error.is_some();
    let usage = response.usage;
    let choice = response.choice;
    content_to_events(
        &choice,
        finish_reason.as_ref(),
        has_tool_calls,
        has_error,
        &usage,
    )
}

fn content_to_events(
    choice: &[AssistantContent],
    finish_reason: Option<&RigFinishReason>,
    has_tool_calls: bool,
    has_error: bool,
    usage: &Usage,
) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    let mut next_ordinal: u32 = 0;
    for content in choice {
        match content {
            AssistantContent::Text(text) => {
                if !text.text.is_empty() {
                    events.push(ModelEvent::TextDelta {
                        delta: text.text.clone(),
                    });
                }
            }
            AssistantContent::Reasoning(reasoning) => {
                if !reasoning.text.is_empty() {
                    events.push(ModelEvent::ReasoningDelta {
                        delta: reasoning.text.clone(),
                    });
                }
            }
            AssistantContent::ToolCall(call) => {
                let mut delta = ToolCallDelta::new(next_ordinal, call.function.raw_arguments());
                next_ordinal = next_ordinal.saturating_add(1);
                if let Some(provider_id) = call.id.provider() {
                    delta.call_id = Some(provider_id.as_str().to_owned());
                }
                delta.name = Some(call.function.name.as_str().to_owned());
                events.push(ModelEvent::ToolCallDelta(delta));
            }
            _ => {}
        }
    }
    let reason = finish_reason_for_response(finish_reason, has_tool_calls, has_error);
    events.push(ModelEvent::Completed {
        finish_reason: reason,
        usage: usage_to_json(usage),
    });
    events
}

enum StreamStep {
    Cancelled,
    TimedOut,
    End,
    Item(Box<Result<Item<RigStreamEvent>, ProviderError>>),
}

enum FinishStep {
    Cancelled,
    TimedOut,
    Finished(Result<StreamFinish, Box<ProviderError>>),
}

async fn next_with_timeout(source: &mut StreamSource, remaining: Option<Duration>) -> StreamStep {
    let item = match remaining {
        Some(duration) => match tokio::time::timeout(duration, source.next_item()).await {
            Ok(item) => item,
            Err(_) => return StreamStep::TimedOut,
        },
        None => source.next_item().await,
    };
    match item {
        Some(result) => StreamStep::Item(Box::new(result)),
        None => StreamStep::End,
    }
}

async fn poll_next_step(
    source: &mut StreamSource,
    cancel_rx: &mut oneshot::Receiver<()>,
    remaining: Option<Duration>,
) -> StreamStep {
    tokio::select! {
        biased;
        _ = &mut *cancel_rx => StreamStep::Cancelled,
        step = next_with_timeout(source, remaining) => step,
    }
}

/// Blocking pull-based neutral stream driven by the shared driver runtime.
///
/// The stream holds only a [`Handle`] clone to the process-wide runtime, never
/// ownership of the runtime itself, so dropping one stream cannot shut down
/// the runtime hosting shared reqwest connection tasks.
pub(crate) struct RigModelStream {
    runtime: Handle,
    source: Option<StreamSource>,
    cancel_rx: oneshot::Receiver<()>,
    cancellation: CancellationToken,
    normalizer: RigStreamNormalizer,
    pending: VecDeque<ModelEvent>,
    finished: bool,
    timeout: Option<Duration>,
    started: Option<Instant>,
    secret: Arc<str>,
}

impl RigModelStream {
    pub(crate) fn new(
        runtime: Handle,
        source: StreamSource,
        cancellation: CancellationToken,
        timeout: Option<Duration>,
        secret: Arc<str>,
    ) -> Self {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let cancel_tx = Mutex::new(Some(cancel_tx));
        cancellation.on_cancel(move || {
            let sender = cancel_tx.lock().ok().and_then(|mut guard| guard.take());
            if let Some(sender) = sender {
                let _ = sender.send(());
            }
        });
        Self {
            runtime,
            source: Some(source),
            cancel_rx,
            cancellation,
            normalizer: RigStreamNormalizer::new(),
            pending: VecDeque::new(),
            finished: false,
            timeout,
            started: None,
            secret,
        }
    }

    fn remaining_timeout(&mut self) -> Option<Duration> {
        let timeout = self.timeout?;
        let started = *self.started.get_or_insert_with(Instant::now);
        let deadline = started.checked_add(timeout)?;
        Some(deadline.saturating_duration_since(Instant::now()))
    }

    fn fail(&mut self, error: ModelError) -> Option<ModelEvent> {
        self.finished = true;
        self.pending.clear();
        self.source = None;
        Some(ModelEvent::Error(error))
    }
}

impl Drop for RigModelStream {
    fn drop(&mut self) {
        self.finished = true;
        self.pending.clear();
        self.source = None;
    }
}

impl ModelStream for RigModelStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        loop {
            if self.finished {
                self.pending.clear();
                return None;
            }
            if self.cancellation.is_cancelled() {
                return self.fail(cancelled_error());
            }
            if let Some(event) = self.pending.pop_front() {
                if event.is_terminal() {
                    self.finished = true;
                    self.pending.clear();
                    self.source = None;
                }
                return Some(event);
            }
            let Some(source) = self.source.take() else {
                self.finished = true;
                return None;
            };
            let remaining = self.remaining_timeout();
            if remaining.is_some_and(|duration| duration.is_zero()) {
                return self.fail(timeout_error());
            }
            let mut source = source;
            let step = {
                let runtime = &self.runtime;
                let cancel_rx = &mut self.cancel_rx;
                runtime.block_on(poll_next_step(&mut source, cancel_rx, remaining))
            };
            match step {
                StreamStep::Cancelled => {
                    drop(source);
                    return self.fail(cancelled_error());
                }
                StreamStep::TimedOut => {
                    drop(source);
                    return self.fail(timeout_error());
                }
                StreamStep::Item(result) => match *result {
                    Ok(item) => {
                        self.source = Some(source);
                        let events = normalize_stream_item(&mut self.normalizer, item);
                        self.pending.extend(events);
                        continue;
                    }
                    Err(error) => {
                        drop(source);
                        let mapped = map_provider_error(&error, Some(self.secret.as_ref()));
                        return self.fail(mapped);
                    }
                },
                StreamStep::End => {
                    let remaining = self.remaining_timeout();
                    if remaining.is_some_and(|duration| duration.is_zero()) {
                        drop(source);
                        return self.fail(timeout_error());
                    }
                    let finish_future = source.finish();
                    let finish = {
                        let runtime = &self.runtime;
                        let cancel_rx = &mut self.cancel_rx;
                        runtime.block_on(async {
                            tokio::select! {
                                biased;
                                _ = &mut *cancel_rx => FinishStep::Cancelled,
                                step = async {
                                    match remaining {
                                        Some(duration) => {
                                            match tokio::time::timeout(duration, finish_future).await {
                                                Ok(result) => FinishStep::Finished(result),
                                                Err(_) => FinishStep::TimedOut,
                                            }
                                        }
                                        None => FinishStep::Finished(finish_future.await),
                                    }
                                } => step,
                            }
                        })
                    };
                    match finish {
                        FinishStep::Cancelled => return self.fail(cancelled_error()),
                        FinishStep::TimedOut => return self.fail(timeout_error()),
                        FinishStep::Finished(Ok(outcome)) => {
                            self.pending.extend(outcome.into_events());
                            continue;
                        }
                        FinishStep::Finished(Err(error)) => {
                            let mapped = map_provider_error(&error, Some(self.secret.as_ref()));
                            return self.fail(mapped);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::{FinishReason, ModelErrorKind};
    use rig_core::http_client::StatusCode;
    use rig_core::message::{CallId, ToolCall, ToolFunction, ToolName};
    use rig_core::streaming::Part;
    use serde_json::json;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    fn tool_name(name: &str) -> ToolName {
        ToolName::new(name).expect("tool name")
    }

    fn fake_stream(
        items: Vec<Result<Item<RigStreamEvent>, ProviderError>>,
        finish: Result<StreamFinish, ProviderError>,
        token: CancellationToken,
    ) -> RigModelStream {
        let runtime = crate::runtime::handle().expect("runtime");
        let source = StreamSource::Fake(Box::new(FakeSource {
            items: Box::new(futures::stream::iter(items)),
            finish: finish.map_err(Box::new),
        }));
        RigModelStream::new(runtime, source, token, None, Arc::from("test-secret"))
    }

    fn complete_meta(finish_reason: Option<RigFinishReason>, usage: Usage) -> StreamFinish {
        StreamFinish::Streamed(Box::new(CompletionMeta {
            finish_reason,
            usage,
            has_tool_calls: false,
            response_error: false,
        }))
    }

    #[test]
    fn inv_mod_1_stream_normalizer_maps_text_reasoning_and_multiple_tool_calls() {
        // INV-MOD-1: rig stream events normalize deterministically in order;
        // empty fragments and unknown payloads add no events.
        let mut normalizer = RigStreamNormalizer::new();
        let first_name = tool_name("echo");
        let second_name = tool_name("lookup");
        let events = [
            StreamEventStart::start(0, PartKind::Reasoning, None),
            RigStreamEvent::Reasoning {
                part: Part::new(0),
                text: "think".to_owned(),
            },
            RigStreamEvent::Reasoning {
                part: Part::new(0),
                text: String::new(),
            },
            RigStreamEvent::End {
                part: Part::new(0),
                content: AssistantContent::reasoning("think"),
            },
            RigStreamEvent::Start {
                part: Part::new(1),
                kind: PartKind::Text,
                name: None,
            },
            RigStreamEvent::Text {
                part: Part::new(1),
                text: "hel".to_owned(),
            },
            RigStreamEvent::Text {
                part: Part::new(1),
                text: String::new(),
            },
            RigStreamEvent::End {
                part: Part::new(1),
                content: AssistantContent::text("hel"),
            },
            RigStreamEvent::Start {
                part: Part::new(2),
                kind: PartKind::ToolCall,
                name: Some(first_name.clone()),
            },
            RigStreamEvent::Arguments {
                part: Part::new(2),
                json: "{\"x\":".to_owned(),
            },
            RigStreamEvent::Start {
                part: Part::new(3),
                kind: PartKind::ToolCall,
                name: Some(second_name.clone()),
            },
            RigStreamEvent::Arguments {
                part: Part::new(3),
                json: "{\"q\":\"a\"}".to_owned(),
            },
            RigStreamEvent::Arguments {
                part: Part::new(2),
                json: "1}".to_owned(),
            },
            RigStreamEvent::End {
                part: Part::new(2),
                content: AssistantContent::tool_call("wire_1", first_name, json!({"x": 1})),
            },
            RigStreamEvent::End {
                part: Part::new(3),
                content: AssistantContent::tool_call("wire_2", second_name, json!({"q": "a"})),
            },
        ];
        let mut normalized = Vec::new();
        for event in events {
            normalized.extend(normalizer.absorb(event));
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
                    index: 1,
                    call_id: None,
                    name: Some("lookup".to_owned()),
                    arguments_delta: "{\"q\":\"a\"}".to_owned(),
                }),
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: None,
                    name: None,
                    arguments_delta: "1}".to_owned(),
                }),
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: Some("wire_1".to_owned()),
                    name: None,
                    arguments_delta: String::new(),
                }),
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 1,
                    call_id: Some("wire_2".to_owned()),
                    name: None,
                    arguments_delta: String::new(),
                }),
            ]
        );
    }

    struct StreamEventStart;

    impl StreamEventStart {
        fn start(part: u32, kind: PartKind, name: Option<ToolName>) -> RigStreamEvent {
            RigStreamEvent::Start {
                part: Part::new(part),
                kind,
                name,
            }
        }
    }

    #[test]
    fn inv_mod_1_stream_normalizer_emits_complete_end_only_tool_calls_and_skips_duplicates() {
        // INV-MOD-1: tool calls delivered only in an End event still emit
        // identity, name, and full arguments; already-streamed text is not
        // duplicated; rig-local call ids are omitted.
        let mut normalizer = RigStreamNormalizer::new();
        let echo = tool_name("echo");
        let events = [
            RigStreamEvent::Start {
                part: Part::new(0),
                kind: PartKind::ToolCall,
                name: Some(echo.clone()),
            },
            RigStreamEvent::End {
                part: Part::new(0),
                content: AssistantContent::tool_call("wire_9", echo.clone(), json!({"k": true})),
            },
            RigStreamEvent::Start {
                part: Part::new(1),
                kind: PartKind::Text,
                name: None,
            },
            RigStreamEvent::End {
                part: Part::new(1),
                content: AssistantContent::text("whole"),
            },
            RigStreamEvent::Start {
                part: Part::new(2),
                kind: PartKind::ToolCall,
                name: Some(echo.clone()),
            },
            RigStreamEvent::End {
                part: Part::new(2),
                content: AssistantContent::ToolCall(ToolCall::new(
                    CallId::from_wire(""),
                    ToolFunction::new(echo, json!({})),
                )),
            },
        ];
        let mut normalized = Vec::new();
        for event in events {
            normalized.extend(normalizer.absorb(event));
        }
        assert_eq!(
            normalized,
            vec![
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: Some("wire_9".to_owned()),
                    name: Some("echo".to_owned()),
                    arguments_delta: "{\"k\":true}".to_owned(),
                }),
                ModelEvent::TextDelta {
                    delta: "whole".to_owned()
                },
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 1,
                    call_id: None,
                    name: Some("echo".to_owned()),
                    arguments_delta: "{}".to_owned(),
                }),
            ]
        );
    }

    #[test]
    fn inv_mod_1_response_content_normalizes_in_order_with_finish_reason_and_usage() {
        // INV-MOD-1: unary response content emits reasoning, text, and tool
        // call events in order, then one completed event with closed finish
        // reason and opaque usage JSON.
        let echo = tool_name("echo");
        let lookup = tool_name("lookup");
        let choice = vec![
            AssistantContent::reasoning("why"),
            AssistantContent::text("answer"),
            AssistantContent::tool_call("wire_a", echo, json!({"a": 1})),
            AssistantContent::tool_call("wire_b", lookup, json!({"b": 2})),
        ];
        let usage = Usage::new().input_tokens(4).output_tokens(3);
        let events = content_to_events(
            &choice,
            Some(&RigFinishReason::ToolCalls),
            true,
            false,
            &usage,
        );
        assert_eq!(
            events,
            vec![
                ModelEvent::ReasoningDelta {
                    delta: "why".to_owned()
                },
                ModelEvent::TextDelta {
                    delta: "answer".to_owned()
                },
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 0,
                    call_id: Some("wire_a".to_owned()),
                    name: Some("echo".to_owned()),
                    arguments_delta: "{\"a\":1}".to_owned(),
                }),
                ModelEvent::ToolCallDelta(ToolCallDelta {
                    index: 1,
                    call_id: Some("wire_b".to_owned()),
                    name: Some("lookup".to_owned()),
                    arguments_delta: "{\"b\":2}".to_owned(),
                }),
                ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: Some(json!({"input_tokens": 4, "output_tokens": 3})),
                },
            ]
        );

        let unknown = content_to_events(
            &[AssistantContent::text("")],
            Some(&RigFinishReason::Other("vendor_custom".to_owned())),
            false,
            true,
            &Usage::default(),
        );
        assert_eq!(
            unknown,
            vec![ModelEvent::Completed {
                finish_reason: FinishReason::Unknown,
                usage: None,
            }]
        );
        assert_eq!(
            response_content_fallback(None, false, true),
            FinishReason::Error
        );
        assert_eq!(
            response_content_fallback(None, true, false),
            FinishReason::ToolCalls
        );
    }

    fn response_content_fallback(
        reason: Option<&RigFinishReason>,
        has_tool_calls: bool,
        has_error: bool,
    ) -> FinishReason {
        content_to_events(&[], reason, has_tool_calls, has_error, &Usage::default())
            .pop()
            .and_then(|event| match event {
                ModelEvent::Completed { finish_reason, .. } => Some(finish_reason),
                _ => None,
            })
            .expect("completed event")
    }

    #[test]
    fn inv_mod_1_unary_source_emits_content_then_completed() {
        // INV-MOD-1: unary replies normalize content in order and end with one
        // completed event carrying finish reason and usage.
        use rig_core::message::Origin;

        let response = CompletionResponse::new(
            vec![
                AssistantContent::reasoning("why"),
                AssistantContent::text("hi"),
                AssistantContent::tool_call("wire_u", tool_name("echo"), json!({"a": 1})),
            ],
            Usage::new().input_tokens(2).output_tokens(1),
            Origin::new("chat", "openai", "test-model"),
            json!({}),
        )
        .with_finish_reason(RigFinishReason::ToolCalls);
        let runtime = crate::runtime::handle().expect("runtime");
        let source = StreamSource::Unary(Box::pin(async move { Ok(response) }));
        let mut stream = RigModelStream::new(
            runtime,
            source,
            CancellationToken::new(),
            None,
            Arc::from("test-secret"),
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::ReasoningDelta {
                delta: "why".to_owned()
            })
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "hi".to_owned()
            })
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::ToolCallDelta(ToolCallDelta {
                index: 0,
                call_id: Some("wire_u".to_owned()),
                name: Some("echo".to_owned()),
                arguments_delta: "{\"a\":1}".to_owned(),
            }))
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::Completed {
                finish_reason: FinishReason::ToolCalls,
                usage: Some(json!({"input_tokens": 2, "output_tokens": 1})),
            })
        );
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_mod_1_stream_adapter_yields_events_then_completed() {
        // INV-MOD-1: the streaming adapter yields normalized deltas in order
        // and one terminal completed event with finish reason and usage.
        let token = CancellationToken::new();
        let usage = Usage::new().input_tokens(5).output_tokens(2);
        let mut stream = fake_stream(
            vec![
                Ok(Item::Event(RigStreamEvent::Text {
                    part: Part::new(0),
                    text: "hello".to_owned(),
                })),
                Ok(Item::Unknown(json!({"ignored": true}).into())),
            ],
            Ok(complete_meta(
                Some(RigFinishReason::Other("vendor_custom".to_owned())),
                usage,
            )),
            token,
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "hello".to_owned()
            })
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::Completed {
                finish_reason: FinishReason::Unknown,
                usage: Some(json!({"input_tokens": 5, "output_tokens": 2})),
            })
        );
        assert_eq!(stream.next_event(), None);
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_mod_1_stream_errors_map_to_neutral_error_and_stop() {
        // INV-MOD-1: in-stream provider errors map to one neutral error event
        // with final retryability and no later completion.
        let token = CancellationToken::new();
        let mut stream = fake_stream(
            vec![
                Ok(Item::Event(RigStreamEvent::Text {
                    part: Part::new(0),
                    text: "partial".to_owned(),
                })),
                Err(ProviderError::from_http_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "boom with test-secret",
                )),
            ],
            Ok(complete_meta(None, Usage::default())),
            token,
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "partial".to_owned()
            })
        );
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), ModelErrorKind::Failed);
                assert!(error.retryable());
                assert_eq!(error.http_status(), Some(500));
                assert_eq!(error.agos_code(), Some("provider_unavailable"));
                assert!(!error.to_string().contains("test-secret"));
                assert!(!format!("{error:?}").contains("test-secret"));
            }
            other => panic!("expected mapped error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);

        let token = CancellationToken::new();
        let mut stream = fake_stream(
            Vec::new(),
            Err(ProviderError::from_http_response(
                StatusCode::TOO_MANY_REQUESTS,
                "slow",
            )),
            token,
        );
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert!(error.retryable());
                assert_eq!(error.http_status(), Some(429));
                assert_eq!(error.agos_code(), Some("rate_limited"));
            }
            other => panic!("expected rate-limit error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_mod_4_pre_cancelled_stream_returns_cancelled_without_polling_source() {
        // INV-MOD-4: a pre-cancelled token yields one non-retryable cancelled
        // error and never produces text or tool events.
        let token = CancellationToken::new();
        token.cancel();
        let mut stream = fake_stream(
            vec![Ok(Item::Event(RigStreamEvent::Text {
                part: Part::new(0),
                text: "late".to_owned(),
            }))],
            Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
            token,
        );
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), ModelErrorKind::Cancelled);
                assert!(!error.retryable());
                assert_eq!(error.agos_code(), Some("cancelled"));
            }
            other => panic!("expected cancelled error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);

        let mut pre = PreCancelledStream::new();
        assert!(matches!(
            pre.next_event(),
            Some(ModelEvent::Error(error)) if error.kind() == ModelErrorKind::Cancelled
        ));
        assert_eq!(pre.next_event(), None);
    }

    #[test]
    fn inv_mod_4_cancellation_mid_stream_discards_late_events() {
        // INV-MOD-4: cancelling after a partial response discards remaining
        // stream events and emits one cancelled terminal error.
        let token = CancellationToken::new();
        let mut stream = fake_stream(
            vec![
                Ok(Item::Event(RigStreamEvent::Text {
                    part: Part::new(0),
                    text: "first".to_owned(),
                })),
                Ok(Item::Event(RigStreamEvent::Text {
                    part: Part::new(0),
                    text: "late".to_owned(),
                })),
            ],
            Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
            token.clone(),
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "first".to_owned()
            })
        );
        token.cancel();
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), ModelErrorKind::Cancelled);
                assert!(!error.retryable());
                assert_eq!(error.agos_code(), Some("cancelled"));
            }
            other => panic!("expected cancelled error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_mod_4_cancellation_after_completion_does_not_rewrite_terminal_event() {
        // INV-MOD-4: a completed stream stays completed; later cancellation
        // does not emit a second terminal error.
        let token = CancellationToken::new();
        let mut stream = fake_stream(
            vec![Ok(Item::Event(RigStreamEvent::Text {
                part: Part::new(0),
                text: "done".to_owned(),
            }))],
            Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
            token.clone(),
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "done".to_owned()
            })
        );
        assert!(matches!(
            stream.next_event(),
            Some(ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                ..
            })
        ));
        token.cancel();
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn inv_mod_4_inflight_cancellation_unblocks_pending_stream() {
        // INV-MOD-4: cancellation while a provider stream is pending wakes the
        // blocking pull promptly and returns a cancelled terminal error.
        struct SignalingPendingStream {
            polled: std::sync::mpsc::Sender<()>,
        }
        impl futures::Stream for SignalingPendingStream {
            type Item = Result<Item<RigStreamEvent>, ProviderError>;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                let _ = self.polled.send(());
                Poll::Pending
            }
        }

        let token = CancellationToken::new();
        let (polled_tx, polled_rx) = std::sync::mpsc::channel();
        let runtime = crate::runtime::handle().expect("runtime");
        let source = StreamSource::Fake(Box::new(FakeSource {
            items: Box::new(SignalingPendingStream { polled: polled_tx }),
            finish: Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
        }));
        let mut stream = RigModelStream::new(
            runtime,
            source,
            token.clone(),
            None,
            Arc::from("test-secret"),
        );
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let event = stream.next_event();
            let _ = done_tx.send((stream, event));
        });
        polled_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("stream polled");
        token.cancel();
        let (_stream, event) = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("cancelled stream returned promptly");
        match event {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), ModelErrorKind::Cancelled);
                assert!(!error.retryable());
            }
            other => panic!("expected cancelled error, got {other:?}"),
        }
        worker.join().expect("worker thread");
    }

    #[test]
    fn drop_releases_source_and_shared_runtime_stays_reusable() {
        // The shared runtime stays alive and usable after dropping a stream;
        // dropping the stream drops only its own source.
        struct DropSignalStream {
            dropped: std::sync::mpsc::Sender<()>,
        }
        impl futures::Stream for DropSignalStream {
            type Item = Result<Item<RigStreamEvent>, ProviderError>;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                Poll::Pending
            }
        }
        impl Drop for DropSignalStream {
            fn drop(&mut self) {
                let _ = self.dropped.send(());
            }
        }

        let runtime = crate::runtime::handle().expect("runtime");
        let before = runtime.id();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let token = CancellationToken::new();
        let source = StreamSource::Fake(Box::new(FakeSource {
            items: Box::new(DropSignalStream {
                dropped: dropped_tx,
            }),
            finish: Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
        }));
        let stream = RigModelStream::new(
            runtime.clone(),
            source,
            token,
            None,
            Arc::from("test-secret"),
        );
        drop(stream);
        dropped_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("source dropped");

        let after = crate::runtime::handle().expect("runtime").id();
        assert_eq!(before, after);
        let token = CancellationToken::new();
        let mut stream = fake_stream(
            vec![Ok(Item::Event(RigStreamEvent::Text {
                part: Part::new(0),
                text: "still works".to_owned(),
            }))],
            Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
            token,
        );
        assert_eq!(
            stream.next_event(),
            Some(ModelEvent::TextDelta {
                delta: "still works".to_owned()
            })
        );
        assert!(matches!(
            stream.next_event(),
            Some(ModelEvent::Completed { .. })
        ));
    }

    #[test]
    fn configured_timeout_maps_to_retryable_timeout_error() {
        struct PendingStream;
        impl futures::Stream for PendingStream {
            type Item = Result<Item<RigStreamEvent>, ProviderError>;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                Poll::Pending
            }
        }

        let runtime = crate::runtime::handle().expect("runtime");
        let token = CancellationToken::new();
        let source = StreamSource::Fake(Box::new(FakeSource {
            items: Box::new(PendingStream),
            finish: Ok(complete_meta(Some(RigFinishReason::Stop), Usage::default())),
        }));
        let mut stream = RigModelStream::new(
            runtime,
            source,
            token,
            Some(Duration::from_millis(10)),
            Arc::from("test-secret"),
        );
        match stream.next_event() {
            Some(ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), ModelErrorKind::Failed);
                assert!(error.retryable());
                assert!(error.is_timeout());
                assert_eq!(error.agos_code(), Some("timeout"));
            }
            other => panic!("expected timeout error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }
}
