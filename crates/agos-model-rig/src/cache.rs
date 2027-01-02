//! Deterministic provider prompt-prefix shape and cache-hit LCP rules.
//!
//! Spec: docs/architecture/models.md

use crate::config::RigProvider;
use crate::error::driver_error;
use crate::mapping::input_to_rig_request;
use agos_model::{ModelError, ModelInput};
use rig_core::completion::CompletionRequest;
use rig_core::message::Message as RigMessage;
use serde_json::json;

/// Which layer stopped the longest common provider prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheDiffLayer {
    /// Provider/model/options identity differed; no prompt prefix can hit.
    ModelOptions,
    /// Serialized leading system prompt differs.
    System,
    /// Serialized tool definitions (order/name/description/schema) differ.
    Tools,
    /// Serialized conversation messages differ at `first_diff_segment`.
    Messages,
    /// Every compared prefix segment matched.
    None,
}

impl CacheDiffLayer {
    /// Stable lowercase layer label for reports and assertions.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ModelOptions => "model_options",
            Self::System => "system",
            Self::Tools => "tools",
            Self::Messages => "messages",
            Self::None => "none",
        }
    }
}

/// Provider-order serialized request prefix for cache analysis.
///
/// Layers follow the user-visible prefix order `system -> tools -> messages`.
/// Each canonical projected message is its own segment. `identity` captures
/// provider/model/options and is a cache
/// gate, not part of prompt bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCachePrefix {
    /// Serialized provider/model/options identity.
    pub identity: Vec<u8>,
    /// Serialized leading system messages in order.
    pub system: Vec<u8>,
    /// Serialized tool definitions in request order.
    pub tools: Vec<u8>,
    /// Serialized non-leading-system messages in request order.
    pub messages: Vec<Vec<u8>>,
}

impl ProviderCachePrefix {
    /// Total prompt-prefix bytes (system + tools + messages, excluding identity).
    pub fn total_bytes(&self) -> u64 {
        self.system.len() as u64
            + self.tools.len() as u64
            + self.messages.iter().map(|m| m.len() as u64).sum::<u64>()
    }

    /// Total prompt-prefix chars (JSON serialization is UTF-8).
    pub fn total_chars(&self) -> u64 {
        chars(&self.system)
            + chars(&self.tools)
            + self.messages.iter().map(|m| chars(m)).sum::<u64>()
    }

    /// Estimate tokens as `ceil(chars / 4)`.
    pub fn total_tokens_est(&self) -> u64 {
        self.total_chars().div_ceil(4)
    }

    /// Return a copy containing only the first `message_count` message segments.
    pub fn with_message_prefix(&self, message_count: usize) -> Self {
        let count = message_count.min(self.messages.len());
        Self {
            identity: self.identity.clone(),
            system: self.system.clone(),
            tools: self.tools.clone(),
            messages: self.messages[..count].to_vec(),
        }
    }
}

/// Longest common provider prefix result between a cached request and an incoming one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CachePrefixMatch {
    /// Fully matched prefix bytes in `system -> tools -> messages` order.
    pub matched_prefix_bytes: u64,
    /// Number of fully matched prefix segments (system + tools + messages).
    pub matched_prefix_segments: u64,
    /// Total prompt-prefix bytes of the incoming request (system + tools + messages).
    pub total_prefix_bytes: u64,
    /// `matched_prefix_bytes / total_prefix_bytes` (`0.0` for identity mismatch).
    pub cache_hit_ratio: f64,
    /// First layer where the provider prefix diverges.
    pub first_diff_layer: CacheDiffLayer,
    /// Segment index within the differing layer (`None` when fully matched).
    pub first_diff_segment: Option<u64>,
    /// Matched prefix chars (`String::chars().count()` over serialized segments).
    pub matched_prefix_chars: u64,
    /// Estimated matched prefix tokens `ceil(matched_prefix_chars / 4)`.
    pub matched_prefix_tokens_est: u64,
    /// Total incoming prefix chars.
    pub total_prefix_chars: u64,
    /// Total incoming estimated tokens `ceil(total_prefix_chars / 4)`.
    pub total_prefix_tokens_est: u64,
}

/// Build the provider-order request prefix for a [`ModelInput`] using the real
/// model-rig conversion and rig request shape (offline, no network).
pub fn provider_cache_prefix(
    provider: RigProvider,
    model: &str,
    input: &ModelInput,
) -> Result<ProviderCachePrefix, ModelError> {
    let request = input_to_rig_request(input)?;
    provider_cache_prefix_from_request(provider, model, &request)
}

/// Build the provider-order prefix from an already converted rig request.
pub fn provider_cache_prefix_from_request(
    provider: RigProvider,
    model: &str,
    request: &CompletionRequest,
) -> Result<ProviderCachePrefix, ModelError> {
    let mut identity_request = request.clone();
    identity_request.chat_history.clear();
    identity_request.tools.clear();
    identity_request.documents.clear();
    let identity = serde_json::to_vec(&json!({
        "provider": provider.as_str(),
        "model": model,
        "request": identity_request,
    }))
    .map_err(|_| driver_error("failed to serialize provider cache identity"))?;

    let mut system_parts: Vec<Vec<u8>> = Vec::new();
    let mut messages = Vec::new();
    let mut leading_system = true;
    for message in &request.chat_history {
        let is_system = matches!(&**message, RigMessage::System { .. });
        let bytes = serde_json::to_vec(&**message)
            .map_err(|_| driver_error("failed to serialize provider cache message"))?;
        if is_system && leading_system {
            system_parts.push(bytes);
        } else {
            leading_system = false;
            messages.push(bytes);
        }
    }
    let system = join_parts(system_parts);
    let tools = serde_json::to_vec(&request.tools)
        .map_err(|_| driver_error("failed to serialize provider cache tools"))?;
    Ok(ProviderCachePrefix {
        identity,
        system,
        tools,
        messages,
    })
}

fn join_parts(parts: Vec<Vec<u8>>) -> Vec<u8> {
    let mut out = Vec::new();
    for (index, part) in parts.into_iter().enumerate() {
        if index > 0 {
            out.push(b'\n');
        }
        out.extend(part);
    }
    out
}

fn chars(bytes: &[u8]) -> u64 {
    String::from_utf8_lossy(bytes).chars().count() as u64
}

/// Compute the longest common provider prefix between a cached request and a
/// new incoming request.
///
/// Cache hits require the same provider/model/options identity and identical
/// leading prefix segments. Segments are compared atomically in provider order
/// (system, tools, each message), so tokens after the first differing segment
/// are never counted as cache hits.
pub fn match_cache_prefix(
    cached: &ProviderCachePrefix,
    incoming: &ProviderCachePrefix,
) -> CachePrefixMatch {
    let total_bytes = incoming.total_bytes();
    let total_chars = incoming.total_chars();
    let zero = CachePrefixMatch {
        matched_prefix_bytes: 0,
        matched_prefix_segments: 0,
        total_prefix_bytes: total_bytes,
        cache_hit_ratio: 0.0,
        first_diff_layer: CacheDiffLayer::ModelOptions,
        first_diff_segment: Some(0),
        matched_prefix_chars: 0,
        matched_prefix_tokens_est: 0,
        total_prefix_chars: total_chars,
        total_prefix_tokens_est: total_chars.div_ceil(4),
    };
    if cached.identity != incoming.identity {
        return zero;
    }

    let mut matched_bytes = 0_u64;
    let mut matched_chars = 0_u64;
    let mut matched_segments = 0_u64;

    macro_rules! finish {
        ($layer:expr, $segment:expr) => {
            CachePrefixMatch {
                matched_prefix_bytes: matched_bytes,
                matched_prefix_segments: matched_segments,
                total_prefix_bytes: total_bytes,
                cache_hit_ratio: if total_bytes == 0 {
                    1.0
                } else {
                    matched_bytes as f64 / total_bytes as f64
                },
                first_diff_layer: $layer,
                first_diff_segment: $segment,
                matched_prefix_chars: matched_chars,
                matched_prefix_tokens_est: matched_chars.div_ceil(4),
                total_prefix_chars: total_chars,
                total_prefix_tokens_est: total_chars.div_ceil(4),
            }
        };
    }

    if cached.system != incoming.system {
        return finish!(CacheDiffLayer::System, Some(0));
    }
    matched_bytes += incoming.system.len() as u64;
    matched_chars += chars(&incoming.system);
    matched_segments += 1;

    if cached.tools != incoming.tools {
        return finish!(CacheDiffLayer::Tools, Some(0));
    }
    matched_bytes += incoming.tools.len() as u64;
    matched_chars += chars(&incoming.tools);
    matched_segments += 1;

    let compared = cached.messages.len().min(incoming.messages.len());
    for index in 0..compared {
        if cached.messages[index] != incoming.messages[index] {
            return finish!(CacheDiffLayer::Messages, Some(index as u64));
        }
        matched_bytes += incoming.messages[index].len() as u64;
        matched_chars += chars(&incoming.messages[index]);
        matched_segments += 1;
    }
    if cached.messages.len() < incoming.messages.len() {
        return finish!(CacheDiffLayer::Messages, Some(cached.messages.len() as u64));
    }
    finish!(CacheDiffLayer::None, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::{
        ContentBlock, ItemType, MemoryContextPayload, Message, MessageId, MessageSource,
        ModelOptions, Provenance, SpecialBlock, SpecialPayload, SystemSection, ThreadId, Timestamp,
        ToolDefinition,
    };
    use serde_json::json;

    fn message(
        id: &str,
        source: MessageSource,
        item_type: Option<ItemType>,
        text: &str,
    ) -> Message {
        Message::from_parts(
            MessageId::parse(format!("msg_{id}")).expect("id"),
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread"),
            source,
            item_type,
            vec![ContentBlock::text(text, Provenance::User)],
            true,
            format!("dedup-{id}"),
            None,
            Timestamp::from_unix_millis(1),
        )
    }

    fn memory_context_message(id: &str, body: &str) -> Message {
        let block = SpecialBlock::new(
            SpecialPayload::MemoryContext(MemoryContextPayload {
                body: body.to_owned(),
            }),
            Provenance::Memory,
        )
        .expect("valid memory context");
        Message::from_parts(
            MessageId::parse(format!("msg_{id}")).expect("id"),
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread"),
            MessageSource::Memory,
            Some(ItemType::Synthetic),
            vec![ContentBlock::special(block)],
            false,
            "",
            None,
            Timestamp::from_unix_millis(1),
        )
    }

    fn sample_input() -> ModelInput {
        ModelInput::new(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a01",
                MessageSource::User,
                Some(ItemType::User),
                "hello",
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a02",
                MessageSource::Model,
                None,
                "hi",
            ),
            memory_context_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a03", "ctx"),
        ])
        .with_system_sections(vec![SystemSection::new(
            Provenance::Memory,
            "<agos_memory_usage>",
            "static usage",
        )])
        .with_tools(vec![
            ToolDefinition::new(
                "lookup",
                json!({"type": "object", "properties": {"q": {"type": "string"}}}),
            )
            .with_description("Look up a value"),
            ToolDefinition::new("echo", json!({"type": "object", "properties": {}}))
                .with_description("Echo a value"),
        ])
        .with_options(ModelOptions::new().with("temperature", 0.25))
    }

    fn prefix(input: &ModelInput) -> ProviderCachePrefix {
        provider_cache_prefix(RigProvider::OpenAiCompatible, "model-a", input).expect("prefix")
    }

    #[test]
    fn cache_prefix_identity_and_full_match_rules() {
        // INV-MOD-5: identical provider/model/options and prefix segments hit 100%.
        let input = sample_input();
        let a = prefix(&input);
        let b = prefix(&input);
        let matched = match_cache_prefix(&a, &b);
        assert_eq!(matched.first_diff_layer, CacheDiffLayer::None);
        assert_eq!(matched.first_diff_segment, None);
        assert_eq!(matched.matched_prefix_bytes, matched.total_prefix_bytes);
        assert_eq!(matched.cache_hit_ratio, 1.0);
        assert_eq!(matched.matched_prefix_segments, 2 + 3);
        assert_eq!(
            matched.matched_prefix_tokens_est,
            matched.matched_prefix_chars.div_ceil(4)
        );

        let shared = match_cache_prefix(&a.with_message_prefix(2), &b.with_message_prefix(2));
        assert_eq!(shared.cache_hit_ratio, 1.0);
        assert_eq!(shared.first_diff_layer, CacheDiffLayer::None);
        assert_eq!(shared.matched_prefix_bytes, shared.total_prefix_bytes);
    }

    #[test]
    fn cache_prefix_diff_layers_system_tools_messages_options_model_and_special() {
        // INV-MOD-5: first differing layer stops the prefix; later tokens never hit.
        let base = sample_input();
        let base_prefix = prefix(&base);

        // One system character changed -> zero matched bytes, System layer.
        let mut system_changed = base.clone();
        system_changed = system_changed.with_system_sections(vec![SystemSection::new(
            Provenance::Memory,
            "<agos_memory_usage>",
            "static usagE",
        )]);
        let changed = match_cache_prefix(&base_prefix, &prefix(&system_changed));
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::System);
        assert_eq!(changed.matched_prefix_bytes, 0);
        assert_eq!(changed.matched_prefix_segments, 0);
        assert_eq!(changed.cache_hit_ratio, 0.0);

        // Tools order changed -> system matches, Tools layer stops.
        let mut tools_reordered = base.clone();
        tools_reordered = tools_reordered.with_tools(vec![
            ToolDefinition::new("echo", json!({"type": "object", "properties": {}}))
                .with_description("Echo a value"),
            ToolDefinition::new(
                "lookup",
                json!({"type": "object", "properties": {"q": {"type": "string"}}}),
            )
            .with_description("Look up a value"),
        ]);
        let changed = match_cache_prefix(&base_prefix, &prefix(&tools_reordered));
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::Tools);
        assert_eq!(
            changed.matched_prefix_bytes,
            base_prefix.system.len() as u64
        );
        assert_eq!(changed.matched_prefix_segments, 1);
        assert!(changed.cache_hit_ratio < 1.0);

        // Tools schema changed -> same layer, matched bytes unchanged.
        let mut schema_changed = base.clone();
        schema_changed = schema_changed.with_tools(vec![
            ToolDefinition::new(
                "lookup",
                json!({"type": "object", "properties": {"q": {"type": "number"}}}),
            )
            .with_description("Look up a value"),
            ToolDefinition::new("echo", json!({"type": "object", "properties": {}}))
                .with_description("Echo a value"),
        ]);
        let changed = match_cache_prefix(&base_prefix, &prefix(&schema_changed));
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::Tools);

        // Shared history message changed -> system+tools match, Messages stops at that segment.
        let mut history_changed = base.clone();
        history_changed = history_changed.with_messages(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a01",
                MessageSource::User,
                Some(ItemType::User),
                "hellO",
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a02",
                MessageSource::Model,
                None,
                "hi",
            ),
            memory_context_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a03", "ctx"),
        ]);
        let changed = match_cache_prefix(&base_prefix, &prefix(&history_changed));
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::Messages);
        assert_eq!(changed.first_diff_segment, Some(0));
        assert_eq!(
            changed.matched_prefix_bytes,
            (base_prefix.system.len() + base_prefix.tools.len()) as u64
        );
        assert_eq!(changed.matched_prefix_segments, 2);

        // Options changed -> identity gate stops before any prompt prefix.
        let options_changed = base
            .clone()
            .with_options(ModelOptions::new().with("temperature", 0.5));
        let changed = match_cache_prefix(&base_prefix, &prefix(&options_changed));
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::ModelOptions);
        assert_eq!(changed.matched_prefix_bytes, 0);
        assert_eq!(changed.cache_hit_ratio, 0.0);

        // Different model -> identity gate stops before any prompt prefix.
        let other_model =
            provider_cache_prefix(RigProvider::OpenAiCompatible, "model-b", &base).expect("prefix");
        let changed = match_cache_prefix(&base_prefix, &other_model);
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::ModelOptions);
        assert_eq!(changed.matched_prefix_bytes, 0);

        // A later canonical MemoryContext special block changes only the
        // Messages layer after the earlier prefix segments.
        let mut special_changed = base.clone();
        special_changed = special_changed.with_messages(vec![
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a01",
                MessageSource::User,
                Some(ItemType::User),
                "hello",
            ),
            message(
                "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a02",
                MessageSource::Model,
                None,
                "hi",
            ),
            memory_context_message("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a03", "different"),
        ]);
        let special_prefix = prefix(&special_changed);
        assert_eq!(special_prefix.system, base_prefix.system);
        assert_eq!(special_prefix.tools, base_prefix.tools);
        let changed = match_cache_prefix(&base_prefix, &special_prefix);
        assert_eq!(changed.first_diff_layer, CacheDiffLayer::Messages);
        assert_eq!(changed.first_diff_segment, Some(2));
        assert_eq!(changed.matched_prefix_segments, 2 + 2);
    }
}
