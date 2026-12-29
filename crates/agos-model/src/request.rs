//! Provider-neutral model request types assembled from canonical domain messages.
//!
//! Spec: docs/architecture/models.md

use agos_domain::{ContentBlock, Message, MessageSource, Provenance};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Cooperative cancellation token shared by a caller and an in-flight model request.
///
/// Cancellation is deterministic and does not read the clock or spawn tasks.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    /// Create a fresh, uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation; all clones observe the cancelled state.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// Provider-neutral tool definition passed in a model request.
///
/// The interpretation of `parameters` as a tool schema is intentionally left
/// opaque until `Q-TOOL-1` is resolved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(default)]
    parameters: Value,
}

impl ToolDefinition {
    /// Construct a tool definition with an opaque JSON parameter schema.
    pub fn new(name: impl Into<String>, parameters: Value) -> Self {
        Self {
            name: name.into(),
            description: None,
            parameters,
        }
    }

    /// Attach a human-readable tool description.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Tool name exposed to the model.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Optional human-readable tool description.
    pub fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    /// Opaque JSON parameter schema.
    pub fn parameters(&self) -> &Value {
        &self.parameters
    }
}

/// Provider-neutral model options as an ordered, opaque JSON object.
///
/// Specific parameter names and model-selection granularity remain open
/// (`Q-MODEL-2`); drivers interpret the entries they support.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModelOptions {
    values: BTreeMap<String, Value>,
}

impl ModelOptions {
    /// Construct empty options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert an option value, returning any previous value.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<Value>) -> Option<Value> {
        self.values.insert(key.into(), value.into())
    }

    /// Builder-style insertion.
    pub fn with(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.insert(key, value);
        self
    }

    /// Borrow an option value by key.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.values.get(key)
    }

    /// Whether no options are set.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Number of configured options.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Iterate over option entries in deterministic key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.values.iter().map(|(key, value)| (key.as_str(), value))
    }

    /// Render options as a JSON object value.
    pub fn as_value(&self) -> Value {
        let mut map = serde_json::Map::new();
        for (key, value) in &self.values {
            map.insert(key.clone(), value.clone());
        }
        Value::Object(map)
    }
}

/// Provider-neutral model request assembled from canonical Agos domain messages.
///
/// The request carries canonical [`Message`] values with their content blocks,
/// provenance, tool definitions, options, and a cancellation token. Conversion
/// of those canonical blocks into a provider protocol belongs to the
/// [`ModelDriver`](crate::ModelDriver) implementation.
#[derive(Debug, Clone)]
pub struct ModelRequest {
    messages: Vec<Message>,
    tools: Vec<ToolDefinition>,
    options: ModelOptions,
    cancellation: CancellationToken,
}

impl ModelRequest {
    /// Construct a request from canonical messages with no tools or options.
    pub fn new(messages: Vec<Message>) -> Self {
        Self {
            messages,
            tools: Vec::new(),
            options: ModelOptions::new(),
            cancellation: CancellationToken::new(),
        }
    }

    /// Replace the request's tool definitions.
    pub fn with_tools(mut self, tools: Vec<ToolDefinition>) -> Self {
        self.tools = tools;
        self
    }

    /// Replace the request's model options.
    pub fn with_options(mut self, options: ModelOptions) -> Self {
        self.options = options;
        self
    }

    /// Attach a cancellation token to the request.
    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Canonical messages in context order.
    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// Tool definitions supplied for this request.
    pub fn tools(&self) -> &[ToolDefinition] {
        &self.tools
    }

    /// Model options for this request.
    pub fn options(&self) -> &ModelOptions {
        &self.options
    }

    /// Cancellation token for this request.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Normalized text of each message (all text content blocks concatenated in order).
    pub fn message_texts(&self) -> Vec<String> {
        self.messages
            .iter()
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect()
            })
            .collect()
    }

    /// Tool names in request order.
    pub fn tool_names(&self) -> Vec<String> {
        self.tools.iter().map(|tool| tool.name.clone()).collect()
    }

    /// Deterministic JSON projection of the model-relevant request content.
    ///
    /// The projection carries `messages` (each with `source` and `content`
    /// blocks including `type`, `text` or future block fields, and
    /// `provenance`), `tools` (name, optional description, and parameters),
    /// and `options`. `source` and `provenance` use the kind-tagged JSON shape
    /// documented in `protocol.md`. Message IDs, thread IDs, timestamps, wake
    /// flags, deduplication keys, and cancellation state are excluded so the
    /// projection stays deterministic and suitable for Mock `subset`
    /// assertions.
    pub fn normalized_json(&self) -> Value {
        let messages = self
            .messages
            .iter()
            .map(|message| {
                json!({
                    "source": source_to_json(message.source()),
                    "content": message
                        .content()
                        .iter()
                        .map(content_block_to_json)
                        .collect::<Vec<_>>(),
                })
            })
            .collect::<Vec<_>>();
        let tools = self
            .tools
            .iter()
            .map(|tool| {
                let mut object = serde_json::Map::new();
                object.insert("name".to_owned(), Value::String(tool.name.clone()));
                if let Some(description) = &tool.description {
                    object.insert("description".to_owned(), Value::String(description.clone()));
                }
                object.insert("parameters".to_owned(), tool.parameters.clone());
                Value::Object(object)
            })
            .collect::<Vec<_>>();
        json!({
            "messages": messages,
            "tools": tools,
            "options": self.options.as_value(),
        })
    }

    /// Stable deterministic fingerprint of the model-relevant request projection.
    ///
    /// The fingerprint covers message sources, content block provenance and
    /// text, tools, and options; it excludes message IDs, timestamps, wake
    /// flags, deduplication keys, and cancellation state. Options and tool
    /// schema hashing uses deterministic JSON serialization.
    pub fn fingerprint(&self) -> String {
        let mut hasher = Fnv1a::new();
        hasher.write_str("agos-model-request-v1");
        hasher.write_u64(self.messages.len() as u64);
        for message in &self.messages {
            hasher.write_str(&source_key(message.source()));
            hasher.write_u64(message.content().len() as u64);
            for block in message.content() {
                match block {
                    ContentBlock::Text { text, provenance } => {
                        hasher.write_str("text");
                        hasher.write_str(&provenance_key(provenance));
                        hasher.write_str(text);
                    }
                    ContentBlock::ToolCall {
                        call_id,
                        name,
                        input,
                        provenance,
                    } => {
                        hasher.write_str("tool_call");
                        hasher.write_str(&provenance_key(provenance));
                        hasher.write_str(name);
                        hasher.write_str(input);
                        hasher.write_str(call_id.as_str());
                    }
                    ContentBlock::ToolResult {
                        call_id,
                        content,
                        is_error,
                        provenance,
                    } => {
                        hasher.write_str("tool_result");
                        hasher.write_str(&provenance_key(provenance));
                        hasher.write_str(call_id.as_str());
                        hasher.write_bytes(&[u8::from(*is_error)]);
                        hasher.write_str(content);
                    }
                    _ => hasher.write_str("other-content-block"),
                }
            }
        }
        hasher.write_u64(self.tools.len() as u64);
        for tool in &self.tools {
            hasher.write_str(&tool.name);
            match &tool.description {
                Some(description) => {
                    hasher.write_bytes(&[1]);
                    hasher.write_str(description);
                }
                None => hasher.write_bytes(&[0]),
            }
            hasher.write_str(&tool.parameters.to_string());
        }
        hasher.write_str(&self.options.as_value().to_string());
        format!("{:016x}", hasher.finish())
    }
}

fn source_to_json(source: &MessageSource) -> Value {
    match source {
        MessageSource::User => json!({"kind": "user"}),
        MessageSource::Client { client_id } => json!({"kind": "client", "client_id": client_id}),
        MessageSource::Model => json!({"kind": "model"}),
        MessageSource::Tool { name } => json!({"kind": "tool", "name": name}),
        MessageSource::Memory => json!({"kind": "memory"}),
        MessageSource::Timer { timer_id } => json!({"kind": "timer", "timer_id": timer_id}),
        MessageSource::Webhook { webhook_id } => {
            json!({"kind": "webhook", "webhook_id": webhook_id})
        }
        MessageSource::Subthread { thread_id } => {
            json!({"kind": "subthread", "thread_id": thread_id.as_str()})
        }
        MessageSource::System => json!({"kind": "system"}),
        _ => json!({"kind": "other"}),
    }
}

fn provenance_to_json(provenance: &Provenance) -> Value {
    match provenance {
        Provenance::User => json!({"kind": "user"}),
        Provenance::Client { client_id } => {
            json!({"kind": "client", "client_id": client_id})
        }
        Provenance::Model { driver, model } => {
            json!({"kind": "model", "driver": driver, "model": model})
        }
        Provenance::Tool { name } => json!({"kind": "tool", "name": name}),
        Provenance::Memory => json!({"kind": "memory"}),
        Provenance::Timer { timer_id } => json!({"kind": "timer", "timer_id": timer_id}),
        Provenance::Webhook { webhook_id } => {
            json!({"kind": "webhook", "webhook_id": webhook_id})
        }
        Provenance::Subthread { thread_id } => {
            json!({"kind": "subthread", "thread_id": thread_id.as_str()})
        }
        Provenance::System => json!({"kind": "system"}),
        _ => json!({"kind": "other"}),
    }
}

fn content_block_to_json(block: &ContentBlock) -> Value {
    match block {
        ContentBlock::Text { text, provenance } => json!({
            "type": "text",
            "text": text,
            "provenance": provenance_to_json(provenance),
        }),
        ContentBlock::ToolCall {
            call_id,
            name,
            input,
            provenance,
        } => {
            let input_value = serde_json::from_str::<Value>(input)
                .unwrap_or_else(|_| Value::String(input.clone()));
            json!({
                "type": "tool_call",
                "call_id": call_id.as_str(),
                "name": name,
                "input": input_value,
                "provenance": provenance_to_json(provenance),
            })
        }
        ContentBlock::ToolResult {
            call_id,
            content,
            is_error,
            provenance,
        } => json!({
            "type": "tool_result",
            "call_id": call_id.as_str(),
            "content": content,
            "is_error": is_error,
            "provenance": provenance_to_json(provenance),
        }),
        _ => json!({"type": "other"}),
    }
}

fn source_key(source: &MessageSource) -> String {
    match source {
        MessageSource::User => "user".to_owned(),
        MessageSource::Client { client_id } => format!("client:{client_id}"),
        MessageSource::Model => "model".to_owned(),
        MessageSource::Tool { name } => format!("tool:{name}"),
        MessageSource::Memory => "memory".to_owned(),
        MessageSource::Timer { timer_id } => format!("timer:{timer_id}"),
        MessageSource::Webhook { webhook_id } => format!("webhook:{webhook_id}"),
        MessageSource::Subthread { thread_id } => format!("subthread:{thread_id}"),
        MessageSource::System => "system".to_owned(),
        _ => "source:other".to_owned(),
    }
}

fn provenance_key(provenance: &Provenance) -> String {
    match provenance {
        Provenance::User => "user".to_owned(),
        Provenance::Client { client_id } => format!("client:{client_id}"),
        Provenance::Model { driver, model } => format!("model:{driver}:{model}"),
        Provenance::Tool { name } => format!("tool:{name}"),
        Provenance::Memory => "memory".to_owned(),
        Provenance::Timer { timer_id } => format!("timer:{timer_id}"),
        Provenance::Webhook { webhook_id } => format!("webhook:{webhook_id}"),
        Provenance::Subthread { thread_id } => format!("subthread:{thread_id}"),
        Provenance::System => "system".to_owned(),
        _ => "provenance:other".to_owned(),
    }
}

struct Fnv1a(u64);

impl Fnv1a {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.write_bytes(&value.to_le_bytes());
    }

    fn write_str(&mut self, value: &str) {
        self.write_u64(value.len() as u64);
        self.write_bytes(value.as_bytes());
    }

    fn finish(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{MessageId, MessageSource, ThreadId, Timestamp};

    fn thread_id() -> ThreadId {
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id")
    }

    fn message(id: &str, source: MessageSource, text: &str, provenance: Provenance) -> Message {
        Message::new(
            MessageId::parse(format!("msg_{id}")).expect("message id"),
            thread_id(),
            source,
            vec![ContentBlock::text(text, provenance)],
            true,
            "dedup",
            Timestamp::from_unix_millis(7),
        )
    }

    #[test]
    fn fingerprint_is_deterministic_and_tracks_model_relevant_projection() {
        let base = ModelRequest::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            MessageSource::User,
            "hello",
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )]);
        let same = base.clone();
        assert_eq!(base.fingerprint(), same.fingerprint());
        assert_eq!(base.message_texts(), vec!["hello".to_owned()]);

        let changed_text = ModelRequest::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            MessageSource::User,
            "hello!",
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )]);
        assert_ne!(base.fingerprint(), changed_text.fingerprint());

        let changed_source = ModelRequest::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            MessageSource::Model,
            "hello",
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )]);
        assert_ne!(base.fingerprint(), changed_source.fingerprint());

        let with_tool = base.clone().with_tools(vec![ToolDefinition::new(
            "search",
            serde_json::json!({"type": "object"}),
        )]);
        assert_eq!(with_tool.tool_names(), vec!["search".to_owned()]);
        assert_ne!(base.fingerprint(), with_tool.fingerprint());

        let with_options = base
            .clone()
            .with_options(ModelOptions::new().with("limit", 4));
        assert_eq!(
            with_options.options().as_value(),
            serde_json::json!({"limit": 4})
        );
        assert_ne!(base.fingerprint(), with_options.fingerprint());
    }

    #[test]
    fn normalized_json_projects_model_relevant_fields_deterministically() {
        // INV-MODEL-2: the normalized request projection stays provider-neutral
        // and carries canonical messages with source, content, and provenance.
        let request = ModelRequest::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            "hello",
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )])
        .with_tools(vec![
            ToolDefinition::new("lookup", json!({"type": "object"}))
                .with_description("Look up a value"),
            ToolDefinition::new("echo", json!({"type": "object"})),
        ])
        .with_options(ModelOptions::new().with("temperature", 0));

        assert_eq!(
            request.normalized_json(),
            json!({
                "messages": [{
                    "source": {"kind": "client", "client_id": "cli"},
                    "content": [{
                        "type": "text",
                        "text": "hello",
                        "provenance": {"kind": "client", "client_id": "cli"},
                    }],
                }],
                "tools": [
                    {
                        "name": "lookup",
                        "description": "Look up a value",
                        "parameters": {"type": "object"},
                    },
                    {
                        "name": "echo",
                        "parameters": {"type": "object"},
                    },
                ],
                "options": {"temperature": 0},
            })
        );

        // Ephemeral message fields and cancellation state are excluded from the
        // deterministic projection.
        let same_projection_with_other_ephemeral_fields = ModelRequest::new(vec![Message::new(
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a9f").expect("message id"),
            thread_id(),
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                "hello",
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
            false,
            "different-dedup",
            Timestamp::from_unix_millis(999),
        )])
        .with_tools(vec![
            ToolDefinition::new("lookup", json!({"type": "object"}))
                .with_description("Look up a value"),
            ToolDefinition::new("echo", json!({"type": "object"})),
        ])
        .with_options(ModelOptions::new().with("temperature", 0))
        .with_cancellation(CancellationToken::new());
        assert_eq!(
            request.normalized_json(),
            same_projection_with_other_ephemeral_fields.normalized_json()
        );
    }

    #[test]
    fn request_preserves_canonical_messages_and_cancellation() {
        let token = CancellationToken::new();
        let request = ModelRequest::new(vec![message(
            "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            MessageSource::User,
            "hello",
            Provenance::System,
        )])
        .with_cancellation(token.clone());

        assert_eq!(request.messages().len(), 1);
        assert_eq!(request.messages()[0].source(), &MessageSource::User);
        assert_eq!(
            request.messages()[0].content()[0].provenance(),
            &Provenance::System
        );
        assert!(!request.cancellation().is_cancelled());
        token.cancel();
        assert!(request.cancellation().is_cancelled());
    }
}
