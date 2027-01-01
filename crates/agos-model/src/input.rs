//! Provider-neutral model input types assembled from canonical domain messages.
//!
//! Spec: docs/architecture/models.md

use crate::cancel::CancellationToken;
use crate::projection::{SystemSection, TailBlock};
use agos_domain::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Provider-neutral tool definition passed in a model input.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDefinition {
    /// Tool name exposed to the model.
    pub name: String,
    /// Optional human-readable tool description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Arbitrary JSON parameter schema.
    pub parameters: Value,
}

impl ToolDefinition {
    /// Construct a tool definition with a JSON parameter schema.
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

    /// JSON parameter schema.
    pub fn parameters(&self) -> &Value {
        &self.parameters
    }
}

/// Provider-neutral model options as an ordered, opaque JSON object.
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

/// Provider-neutral model input assembled from canonical Agos messages.
///
/// Input carries canonical messages in chain order, neutral tool definitions,
/// request options, ordered static system sections, ordered tail blocks, and a
/// cancellation token. Static system sections and tail blocks are request-only
/// overlays; they are never canonical messages or thread history. IDs, thread
/// ownership, timestamps, and other transport metadata remain on the canonical
/// messages but are excluded from normalized JSON and fingerprints.
#[derive(Debug, Clone)]
pub struct ModelInput {
    messages: Vec<Message>,
    system_sections: Vec<SystemSection>,
    tail_blocks: Vec<TailBlock>,
    tools: Vec<ToolDefinition>,
    options: ModelOptions,
    cancellation: CancellationToken,
}

impl ModelInput {
    /// Construct input from canonical messages with no tools, tail blocks, or options.
    pub fn new(messages: Vec<Message>) -> Self {
        Self {
            messages,
            system_sections: Vec::new(),
            tail_blocks: Vec::new(),
            tools: Vec::new(),
            options: ModelOptions::new(),
            cancellation: CancellationToken::new(),
        }
    }

    /// Replace the canonical messages.
    pub fn with_messages(mut self, messages: Vec<Message>) -> Self {
        self.messages = messages;
        self
    }

    /// Replace the ordered static system sections.
    pub fn with_system_sections(mut self, system_sections: Vec<SystemSection>) -> Self {
        self.system_sections = system_sections;
        self
    }

    /// Append one static system section after existing sections.
    pub fn with_system_section(mut self, system_section: SystemSection) -> Self {
        self.system_sections.push(system_section);
        self
    }

    /// Replace the tail blocks.
    pub fn with_tail_blocks(mut self, tail_blocks: Vec<TailBlock>) -> Self {
        self.tail_blocks = tail_blocks;
        self
    }

    /// Append one tail block after existing tail blocks.
    pub fn with_tail_block(mut self, tail_block: TailBlock) -> Self {
        self.tail_blocks.push(tail_block);
        self
    }

    /// Replace the tool definitions.
    pub fn with_tools(mut self, tools: Vec<ToolDefinition>) -> Self {
        self.tools = tools;
        self
    }

    /// Replace the model options.
    pub fn with_options(mut self, options: ModelOptions) -> Self {
        self.options = options;
        self
    }

    /// Attach a cancellation token to the input.
    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Canonical messages in context order.
    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// Static system sections in provider order.
    pub fn system_sections(&self) -> &[SystemSection] {
        &self.system_sections
    }

    /// Tail blocks in composer order.
    pub fn tail_blocks(&self) -> &[TailBlock] {
        &self.tail_blocks
    }

    /// Tool definitions supplied for this input.
    pub fn tools(&self) -> &[ToolDefinition] {
        &self.tools
    }

    /// Model options for this input.
    pub fn options(&self) -> &ModelOptions {
        &self.options
    }

    /// Cancellation token for this input.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Tool names in input order.
    pub fn tool_names(&self) -> Vec<String> {
        self.tools.iter().map(|tool| tool.name.clone()).collect()
    }

    /// Normalized text of each canonical message (text blocks concatenated in order).
    pub fn message_texts(&self) -> Vec<String> {
        self.messages
            .iter()
            .map(|message| {
                message
                    .content
                    .iter()
                    .filter_map(|block| block.text_content())
                    .collect()
            })
            .collect()
    }
}
