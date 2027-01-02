//! Pure projection helpers, tail blocks, normalized JSON, and fingerprints.
//!
//! Spec: docs/architecture/models.md

use crate::input::{ModelInput, ModelOptions, ToolDefinition};
use agos_domain::{
    ContentBlock, ItemType, JsonValue, Message, MessageSource, Provenance, SPECIAL_FORMAT_VERSION,
    SpecialBlock, SpecialBlockError, SpecialKind, SpecialPayload,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::fmt;

/// Convert a domain tool parameter value into a provider-neutral JSON schema.
///
/// `JsonValue::Null` is unconstrained in the tool layer; providers receive the
/// canonical empty object schema. Other values are encoded as ordinary JSON.
pub fn tool_schema_from_domain(parameters: &JsonValue) -> Value {
    match parameters {
        JsonValue::Null => json!({"type": "object", "properties": {}}),
        other => serde_json::to_value(other).unwrap_or_else(|_| json!({})),
    }
}

pub use agos_domain::special::{
    BACKGROUND_TASK_SNAPSHOT_MARKER, CORRECTION_MARKER, ERROR_CONTEXT_MARKER, FORK_HINT_MARKER,
    JOB_NOTIFICATION_MARKER, MEMORY_CHANGE_MARKER, MEMORY_COLLECT_MARKER, MEMORY_CONTEXT_MARKER,
    MEMORY_RECALL_MARKER, MEMORY_TIDY_MARKER, RESTART_NOTICE_MARKER, SUBAGENT_NOTIFICATION_MARKER,
    SUBAGENT_PROMPT_MARKER, TOOL_PERMISSIONS_MARKER, TOOL_UNAVAILABLE_MARKER,
    UNFINISHED_TOOL_CALLS_MARKER,
};

/// Provider-neutral role a projected message is exposed under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectedRole {
    /// System instructions or notes.
    System,
    /// User-role input, tool results, and synthetic inputs.
    User,
    /// Assistant/model history.
    Assistant,
}

impl ProjectedRole {
    /// Stable lowercase role name used by normalized projections.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
        }
    }
}

impl fmt::Display for ProjectedRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Derive the deterministic projected role from canonical source and item type.
///
/// Rules: `Model` projects as assistant; `System` without an inbox item type
/// projects as system; all other messages (including synthetic inbox items and
/// tool results) project as user. Provenance is preserved unchanged.
pub fn projected_role(source: &MessageSource, item_type: Option<ItemType>) -> ProjectedRole {
    if matches!(source, MessageSource::Model) {
        return ProjectedRole::Assistant;
    }
    if item_type.is_none() && matches!(source, MessageSource::System) {
        return ProjectedRole::System;
    }
    ProjectedRole::User
}

/// Kind of a model input tail block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TailBlockKind {
    /// Extension-provided context (for example memory context), kept at the end.
    Context,
    /// Deterministic system notice (for example error context or tool unavailable).
    Notice,
}

/// Stable marker identity carried by a tail block.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StableMarker(String);

impl StableMarker {
    /// Construct a stable marker from its canonical string.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the marker string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StableMarker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for StableMarker {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl From<String> for StableMarker {
    fn from(value: String) -> Self {
        Self(value)
    }
}

/// Static system section contributed before canonical messages.
///
/// Sections are request-only overlays (never canonical history). Vector order
/// is provider order; the marker is the stable identity of the section and the
/// provenance records its origin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemSection {
    /// Origin provenance retained in the projection.
    pub provenance: Provenance,
    /// Stable marker identity.
    pub marker: StableMarker,
    /// Stable text content of the section.
    pub content: String,
}

impl SystemSection {
    /// Construct a static system section.
    pub fn new(
        provenance: Provenance,
        marker: impl Into<StableMarker>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            provenance,
            marker: marker.into(),
            content: content.into(),
        }
    }
}

/// Render a marked block deterministically, preserving its marker and content.
///
/// Empty content renders as an empty string. Content that already contains its
/// marker is used unchanged. A marker of the form `<name>` wraps content that
/// does not yet carry it with a matching closing tag; any other non-empty
/// marker is prefixed on its own line. A marker empty is ignored.
pub fn render_marked_block(marker: &str, content: &str) -> String {
    if content.is_empty() {
        return String::new();
    }
    if marker.is_empty() {
        return content.to_owned();
    }
    if content.contains(marker) {
        return content.to_owned();
    }
    if let Some(inner) = marker
        .strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
        .filter(|inner| !inner.is_empty() && !inner.chars().any(char::is_whitespace))
    {
        return format!("{marker}\n{content}\n</{inner}>");
    }
    format!("{marker}\n{content}")
}

/// Render a canonical special block deterministically with its stable marker.
///
/// The canonical payload stores bare content (no outer marker). The renderer
/// validates the block, serializes the bare body, and wraps it with the stable
/// marker exactly once. Empty bodies and payloads containing the outer marker
/// are rejected.
pub fn render_special_block(
    kind: SpecialKind,
    payload: &SpecialPayload,
) -> Result<String, SpecialBlockError> {
    if kind != payload.kind() {
        return Err(SpecialBlockError::new(
            "special block kind does not match payload variant",
        ));
    }
    let block = SpecialBlock {
        kind,
        marker: payload.marker().to_owned(),
        provenance: Provenance::System,
        format_version: SPECIAL_FORMAT_VERSION,
        payload: payload.clone(),
    };
    block.validate()?;
    let body = match payload {
        SpecialPayload::MemoryContext(payload) => payload.body.clone(),
        SpecialPayload::TaskInstruction(payload) => payload.body.clone(),
        _ => serde_json::to_string(payload)
            .map_err(|_| SpecialBlockError::new("special block payload could not be serialized"))?,
    };
    if body.is_empty() {
        return Err(SpecialBlockError::new(
            "special block rendered body must not be empty",
        ));
    }
    let marker = payload.marker();
    if body.contains(marker) {
        return Err(SpecialBlockError::new(
            "special block body must not contain its outer marker",
        ));
    }
    let inner = marker
        .strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
        .filter(|inner| !inner.is_empty() && !inner.chars().any(char::is_whitespace));
    match inner {
        Some(inner) => Ok(format!("{marker}\n{body}\n</{inner}>")),
        None => Ok(format!("{marker}\n{body}")),
    }
}

/// Validate and render a complete [`SpecialBlock`] deterministically.
pub fn render_special(block: &SpecialBlock) -> Result<String, SpecialBlockError> {
    block.validate()?;
    render_special_block(block.kind, &block.payload)
}

/// Tail block appended after canonical messages for one model request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TailBlock {
    /// Context or Notice classification.
    pub kind: TailBlockKind,
    /// Origin provenance retained in the projection.
    pub provenance: Provenance,
    /// Stable marker identity.
    pub marker: StableMarker,
    /// Stable text content of the block.
    pub content: String,
}

impl TailBlock {
    /// Construct a Context tail block.
    pub fn context(
        provenance: Provenance,
        marker: impl Into<StableMarker>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            kind: TailBlockKind::Context,
            provenance,
            marker: marker.into(),
            content: content.into(),
        }
    }

    /// Construct a Notice tail block.
    pub fn notice(
        provenance: Provenance,
        marker: impl Into<StableMarker>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            kind: TailBlockKind::Notice,
            provenance,
            marker: marker.into(),
            content: content.into(),
        }
    }
}

/// Assemble a Full projection input from chain-order messages, tools, options, and tail blocks.
///
/// Tail blocks are kept in the provided order; the composer keeps the final
/// `Context` block last adjacent to the newest input. Static system sections
/// are attached separately through [`ModelInput::with_system_sections`].
pub fn assemble_full_input(
    messages: impl IntoIterator<Item = Message>,
    tools: Vec<ToolDefinition>,
    options: ModelOptions,
    tail_blocks: Vec<TailBlock>,
) -> ModelInput {
    ModelInput::new(messages.into_iter().collect())
        .with_tools(tools)
        .with_options(options)
        .with_tail_blocks(tail_blocks)
}

impl ModelInput {
    /// Deterministic normalized JSON projection of model-relevant input.
    ///
    /// The shape is `{messages, tail_blocks, tools, options}` where each message
    /// carries `source`, `item_type`, projected `role`, and `content`; no message
    /// IDs, thread IDs, timestamps, wake flags, dedup keys, or metadata appear.
    pub fn normalized_json(&self) -> Value {
        normalized_json(self)
    }

    /// Stable fingerprint derived from [`ModelInput::normalized_json`].
    pub fn fingerprint(&self) -> String {
        fingerprint(self)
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
        MessageSource::Subthread { .. } => json!({"kind": "subthread"}),
        MessageSource::System => json!({"kind": "system"}),
    }
}

fn provenance_to_json(provenance: &Provenance) -> Value {
    match provenance {
        Provenance::User => json!({"kind": "user"}),
        Provenance::Client { client_id } => json!({"kind": "client", "client_id": client_id}),
        Provenance::Model { driver, model } => {
            json!({"kind": "model", "driver": driver, "model": model})
        }
        Provenance::Tool { name } => json!({"kind": "tool", "name": name}),
        Provenance::Memory => json!({"kind": "memory"}),
        Provenance::Timer { timer_id } => json!({"kind": "timer", "timer_id": timer_id}),
        Provenance::Webhook { webhook_id } => {
            json!({"kind": "webhook", "webhook_id": webhook_id})
        }
        Provenance::Subthread { .. } => json!({"kind": "subthread"}),
        Provenance::System => json!({"kind": "system"}),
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
            name,
            input,
            provenance,
            ..
        } => json!({
            "type": "tool_call",
            "name": name,
            "input": input,
            "provenance": provenance_to_json(provenance),
        }),
        ContentBlock::ToolResult {
            content,
            is_error,
            provenance,
            ..
        } => json!({
            "type": "tool_result",
            "content": content,
            "is_error": is_error,
            "provenance": provenance_to_json(provenance),
        }),
        ContentBlock::Special(block) => json!({
            "type": "special",
            "kind": block.kind.as_str(),
            "format_version": block.format_version,
            "marker": block.marker,
            "provenance": provenance_to_json(&block.provenance),
            "payload": serde_json::to_value(&block.payload).unwrap_or(Value::Null),
        }),
    }
}

fn item_type_to_json(item_type: Option<ItemType>) -> Value {
    item_type.map_or(Value::Null, |item_type| {
        Value::String(
            match item_type {
                ItemType::User => "user",
                ItemType::Synthetic => "synthetic",
            }
            .to_owned(),
        )
    })
}

fn message_to_json(message: &Message) -> Value {
    json!({
        "source": source_to_json(&message.source),
        "item_type": item_type_to_json(message.item_type),
        "role": projected_role(&message.source, message.item_type).as_str(),
        "content": message.content.iter().map(content_block_to_json).collect::<Vec<_>>(),
    })
}

fn system_section_to_json(section: &SystemSection) -> Value {
    json!({
        "provenance": provenance_to_json(&section.provenance),
        "marker": section.marker.as_str(),
        "content": section.content,
    })
}

fn tail_block_to_json(block: &TailBlock) -> Value {
    json!({
        "kind": match block.kind {
            TailBlockKind::Context => "context",
            TailBlockKind::Notice => "notice",
        },
        "provenance": provenance_to_json(&block.provenance),
        "marker": block.marker.as_str(),
        "content": block.content,
    })
}

fn tool_to_json(tool: &ToolDefinition) -> Value {
    let mut object = Map::new();
    object.insert("name".to_owned(), Value::String(tool.name.clone()));
    if let Some(description) = &tool.description {
        object.insert("description".to_owned(), Value::String(description.clone()));
    }
    object.insert("parameters".to_owned(), tool.parameters.clone());
    Value::Object(object)
}

/// Deterministic normalized JSON projection of a model input.
///
/// Includes only source, item type, projected role, content, system sections,
/// tail blocks, tools, and options; excludes all IDs, thread IDs, and
/// timestamps.
pub fn normalized_json(input: &ModelInput) -> Value {
    let messages = input
        .messages()
        .iter()
        .map(message_to_json)
        .collect::<Vec<_>>();
    let system_sections = input
        .system_sections()
        .iter()
        .map(system_section_to_json)
        .collect::<Vec<_>>();
    let tail_blocks = input
        .tail_blocks()
        .iter()
        .map(tail_block_to_json)
        .collect::<Vec<_>>();
    let tools = input.tools().iter().map(tool_to_json).collect::<Vec<_>>();
    json!({
        "messages": messages,
        "system_sections": system_sections,
        "tail_blocks": tail_blocks,
        "tools": tools,
        "options": input.options().as_value(),
    })
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Stable fingerprint of a model input's normalized JSON.
///
/// The version prefix is fixed (`agos-model-input-v1`), the normalized JSON is
/// serialized with deterministic object key order, and the UTF-8 bytes are
/// hashed with 64-bit FNV-1a formatted as 16 lowercase hex digits.
pub fn fingerprint(input: &ModelInput) -> String {
    let normalized = normalized_json(input);
    let canonical =
        serde_json::to_string(&normalized).expect("JSON value serialization cannot fail");
    let mut bytes = Vec::with_capacity(canonical.len() + 20);
    bytes.extend_from_slice(b"agos-model-input-v1\0");
    bytes.extend_from_slice(canonical.as_bytes());
    format!("{:016x}", fnv1a64(&bytes))
}
