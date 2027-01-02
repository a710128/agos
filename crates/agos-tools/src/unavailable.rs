//! Tool unavailable persistence payload and signature built from history and registry.
//!
//! Spec: docs/architecture/tools.md

use agos_domain::special::{TOOL_AVAILABLE_MESSAGE, TOOL_UNAVAILABLE_MESSAGE};
use agos_domain::{
    ContentBlock, EventPayload, LogicalHistory, Message, MessageId, MessageSource, Provenance,
    SpecialKind, SpecialPayload, ToolCallId, ToolUnavailablePayload, ToolUnavailableStatus,
};
use agos_model::TOOL_UNAVAILABLE_MARKER;
use std::collections::{BTreeMap, BTreeSet};

/// Marker constant re-exported for callers building notices.
pub const TOOL_UNAVAILABLE_MARKER_TEXT: &str = TOOL_UNAVAILABLE_MARKER;

/// Reference provenance kind for one referenced tool name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ToolReferenceKind {
    /// Canonical tool-call content block.
    ToolCallBlock,
    /// Tool result message/provenance.
    ToolResult,
    /// `tool.call.started` event.
    ToolCallStarted,
    /// `job.started` event.
    JobStarted,
    /// Explicit external reference such as a restore snapshot.
    Snapshot,
    /// Explicit external reference such as a fork prefix.
    ForkPrefix,
}

impl ToolReferenceKind {
    /// Stable lowercase kind label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ToolCallBlock => "tool_call",
            Self::ToolResult => "tool_result",
            Self::ToolCallStarted => "tool.call.started",
            Self::JobStarted => "job.started",
            Self::Snapshot => "snapshot",
            Self::ForkPrefix => "fork_prefix",
        }
    }
}

/// One persisted reference to a tool name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ToolReference {
    /// Referenced tool name.
    pub tool_name: String,
    /// Reference kind.
    pub kind: ToolReferenceKind,
    /// Optional message id carrying the reference.
    pub message_id: Option<MessageId>,
    /// Optional tool call/job id.
    pub call_id: Option<ToolCallId>,
    /// Optional external source label (snapshot, fork segment, etc.).
    pub source: Option<String>,
}

impl ToolReference {
    /// Construct an explicit snapshot reference.
    pub fn snapshot(tool_name: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            tool_name: tool_name.into(),
            kind: ToolReferenceKind::Snapshot,
            message_id: None,
            call_id: None,
            source: Some(source.into()),
        }
    }

    /// Construct an explicit fork-prefix reference.
    pub fn fork_prefix(tool_name: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            tool_name: tool_name.into(),
            kind: ToolReferenceKind::ForkPrefix,
            message_id: None,
            call_id: None,
            source: Some(source.into()),
        }
    }

    fn sort_key(&self) -> (String, u8, String, String, String) {
        (
            self.tool_name.clone(),
            match self.kind {
                ToolReferenceKind::ToolCallBlock => 0,
                ToolReferenceKind::ToolResult => 1,
                ToolReferenceKind::ToolCallStarted => 2,
                ToolReferenceKind::JobStarted => 3,
                ToolReferenceKind::Snapshot => 4,
                ToolReferenceKind::ForkPrefix => 5,
            },
            self.message_id
                .as_ref()
                .map(|id| id.as_str().to_owned())
                .unwrap_or_default(),
            self.call_id
                .as_ref()
                .map(|id| id.as_str().to_owned())
                .unwrap_or_default(),
            self.source.clone().unwrap_or_default(),
        )
    }

    fn render(&self) -> String {
        let mut parts = vec![self.kind.as_str().to_owned()];
        if let Some(message_id) = &self.message_id {
            parts.push(format!("message={message_id}"));
        }
        if let Some(call_id) = &self.call_id {
            parts.push(format!("call={call_id}"));
        }
        if let Some(source) = &self.source {
            parts.push(format!("source={source}"));
        }
        format!("{} ({})", self.tool_name, parts.join(", "))
    }
}

fn is_cancel_closure_message(message: &Message) -> bool {
    if message.content.len() != 1 {
        return false;
    }
    matches!(
        &message.content[0],
        ContentBlock::ToolResult { content, .. }
            if content == "cancelled by recovery" || content == "cancelled by fork"
    )
}

/// Collect positioned tool-name references from logical history.
///
/// The position is `(segment_index, message_index)` in chain order. Events are
/// anchored to their referenced reply message when present so fork/recovery
/// ordering follows segment-chain order. Cancellation-closure ToolResults and
/// special blocks are excluded to avoid self-triggering detection.
type ReferencePosition = (usize, usize);
type LastToolUnavailable = Option<(ReferencePosition, ToolUnavailablePayload)>;

fn collect_positioned_references(
    history: &LogicalHistory,
) -> (Vec<(ToolReference, ReferencePosition)>, LastToolUnavailable) {
    let mut message_positions: BTreeMap<MessageId, (usize, usize)> = BTreeMap::new();
    for (seg_idx, segment) in history.segments().iter().enumerate() {
        for (msg_idx, message) in segment.messages.iter().enumerate() {
            message_positions.insert(message.id.clone(), (seg_idx, msg_idx));
        }
    }
    let mut refs = Vec::new();
    let mut last_unavailable: Option<((usize, usize), ToolUnavailablePayload)> = None;
    for (seg_idx, segment) in history.segments().iter().enumerate() {
        for (msg_idx, message) in segment.messages.iter().enumerate() {
            let position = (seg_idx, msg_idx);
            for block in &message.content {
                if let ContentBlock::Special(special) = block
                    && special.kind == SpecialKind::ToolUnavailable
                    && let SpecialPayload::ToolUnavailable(payload) = &special.payload
                {
                    last_unavailable = Some((position, payload.clone()));
                }
            }
            if is_cancel_closure_message(message) {
                continue;
            }
            let mut message_refs = Vec::new();
            collect_message_references(message, &mut message_refs);
            for reference in message_refs {
                refs.push((reference, position));
            }
        }
    }
    for (seg_idx, segment) in history.segments().iter().enumerate() {
        for event in segment.events.iter() {
            let (tool_name, kind, message_id, call_id) = match &event.payload {
                EventPayload::ToolCallStarted(payload) if !payload.tool_name.is_empty() => (
                    payload.tool_name.clone(),
                    ToolReferenceKind::ToolCallStarted,
                    payload.reply_message_id.clone(),
                    payload.call_id.clone(),
                ),
                EventPayload::JobStarted(payload) if !payload.tool_name.is_empty() => (
                    payload.tool_name.clone(),
                    ToolReferenceKind::JobStarted,
                    payload.reply_message_id.clone(),
                    payload.job_id.clone(),
                ),
                _ => continue,
            };
            let position = message_positions
                .get(&message_id)
                .copied()
                .unwrap_or((seg_idx, usize::MAX));
            refs.push((
                ToolReference {
                    tool_name,
                    kind,
                    message_id: Some(message_id),
                    call_id: Some(call_id),
                    source: None,
                },
                position,
            ));
        }
    }
    let _ = message_positions;
    (refs, last_unavailable)
}

/// Collect tool-name references from messages/events in a logical history.
pub fn collect_tool_references(history: &LogicalHistory) -> Vec<ToolReference> {
    let (positioned, _) = collect_positioned_references(history);
    let mut refs: Vec<ToolReference> = positioned.into_iter().map(|(r, _)| r).collect();
    refs.sort_by_key(ToolReference::sort_key);
    refs.dedup();
    refs
}

fn collect_message_references(message: &Message, refs: &mut Vec<ToolReference>) {
    if message
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::Special(_)))
    {
        return;
    }
    if let MessageSource::Tool { name } = &message.source
        && !name.is_empty()
    {
        refs.push(ToolReference {
            tool_name: name.clone(),
            kind: ToolReferenceKind::ToolResult,
            message_id: Some(message.id.clone()),
            call_id: None,
            source: None,
        });
    }
    for block in &message.content {
        match block {
            ContentBlock::ToolCall { call_id, name, .. } => {
                if !name.is_empty() {
                    refs.push(ToolReference {
                        tool_name: name.clone(),
                        kind: ToolReferenceKind::ToolCallBlock,
                        message_id: Some(message.id.clone()),
                        call_id: Some(call_id.clone()),
                        source: None,
                    });
                }
            }
            ContentBlock::ToolResult {
                call_id,
                provenance,
                ..
            } => {
                if let Provenance::Tool { name } = provenance
                    && !name.is_empty()
                {
                    refs.push(ToolReference {
                        tool_name: name.clone(),
                        kind: ToolReferenceKind::ToolResult,
                        message_id: Some(message.id.clone()),
                        call_id: Some(call_id.clone()),
                        source: None,
                    });
                }
            }
            ContentBlock::Text { provenance, .. } => {
                if let Provenance::Tool { name } = provenance
                    && !name.is_empty()
                {
                    refs.push(ToolReference {
                        tool_name: name.clone(),
                        kind: ToolReferenceKind::ToolResult,
                        message_id: Some(message.id.clone()),
                        call_id: None,
                        source: None,
                    });
                }
            }
            ContentBlock::Special(_) => {}
        }
    }
}

/// Collect snapshot references from restored open tool calls and Job facts.
pub fn restored_tool_references(
    open_tools: &[agos_thread::RestoredToolCall],
    jobs: &[agos_thread::RestoredJob],
) -> Vec<ToolReference> {
    let mut refs = Vec::new();
    for tool in open_tools {
        refs.push(ToolReference {
            tool_name: tool.tool_name.clone(),
            kind: ToolReferenceKind::Snapshot,
            message_id: None,
            call_id: Some(tool.call_id.clone()),
            source: Some("recovery_snapshot".to_owned()),
        });
    }
    for job in jobs {
        refs.push(ToolReference {
            tool_name: job.tool_name.clone(),
            kind: ToolReferenceKind::Snapshot,
            message_id: None,
            call_id: Some(job.job_id.clone()),
            source: Some("recovery_snapshot".to_owned()),
        });
    }
    refs.sort_by_key(ToolReference::sort_key);
    refs.dedup();
    refs
}

/// Missing tool names sorted and deduplicated.
pub fn missing_tool_names(
    references: &[ToolReference],
    is_available: impl Fn(&str) -> bool,
) -> Vec<String> {
    let mut missing: BTreeSet<String> = BTreeSet::new();
    for reference in references {
        if !is_available(&reference.tool_name) {
            missing.insert(reference.tool_name.clone());
        }
    }
    missing.into_iter().collect()
}

/// Render the deterministic diagnostic `<agos_tool_unavailable>` content.
pub fn tool_unavailable_content(references: &[ToolReference], missing: &[String]) -> String {
    let missing_set: BTreeSet<&str> = missing.iter().map(String::as_str).collect();
    let mut lines = vec![TOOL_UNAVAILABLE_MARKER.to_owned()];
    lines.push(format!(
        "Tools referenced by history are no longer registered: {}",
        missing.join(", ")
    ));
    let mut grouped: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for reference in references {
        if missing_set.contains(reference.tool_name.as_str()) {
            grouped
                .entry(reference.tool_name.as_str())
                .or_default()
                .push(reference.render());
        }
    }
    for (name, entries) in grouped {
        lines.push(format!("{name}: {}", entries.join("; ")));
    }
    lines.join("\n")
}

fn unavailable_payload(tools: Vec<String>) -> ToolUnavailablePayload {
    ToolUnavailablePayload {
        status: ToolUnavailableStatus::Unavailable,
        message: TOOL_UNAVAILABLE_MESSAGE.to_owned(),
        tools,
    }
}

fn available_payload(tools: Vec<String>) -> ToolUnavailablePayload {
    ToolUnavailablePayload {
        status: ToolUnavailableStatus::Available,
        message: TOOL_AVAILABLE_MESSAGE.to_owned(),
        tools,
    }
}

/// Compute the canonical `ToolUnavailable` payload if the missing-tool
/// signature changed. The same missing set with no new references to those
/// tools does not repeat a block; recovery to available appends one available
/// block naming the previously unavailable tools. Waitability changes do not
/// trigger detection (only registry membership).
pub fn tool_unavailable_payload(
    history: &LogicalHistory,
    is_available: impl Fn(&str) -> bool,
) -> Option<ToolUnavailablePayload> {
    let (positioned, last_unavailable) = collect_positioned_references(history);
    let refs: Vec<ToolReference> = positioned
        .iter()
        .map(|(reference, _)| reference.clone())
        .collect();
    let missing = missing_tool_names(&refs, &is_available);
    match (missing.is_empty(), last_unavailable) {
        (true, Some((_, last))) if last.status == ToolUnavailableStatus::Unavailable => {
            if !last.tools.is_empty() {
                Some(available_payload(last.tools))
            } else {
                None
            }
        }
        (true, _) => None,
        (false, Some((position, last)))
            if last.status == ToolUnavailableStatus::Unavailable && last.tools == missing =>
        {
            let missing_set: BTreeSet<&str> = missing.iter().map(String::as_str).collect();
            let new_reference_after_block = positioned.iter().any(|(reference, pos)| {
                *pos > position && missing_set.contains(reference.tool_name.as_str())
            });
            if new_reference_after_block {
                Some(unavailable_payload(missing))
            } else {
                None
            }
        }
        (false, _) => Some(unavailable_payload(missing)),
    }
}

/// Compute the canonical `ToolUnavailable` payload from a logical history and
/// availability predicate.
pub fn tool_unavailable_payload_for_history(
    history: &LogicalHistory,
    is_available: impl Fn(&str) -> bool,
) -> Option<ToolUnavailablePayload> {
    tool_unavailable_payload(history, is_available)
}
