//! Tool unavailable notice built purely from persisted history and registry.
//!
//! Spec: docs/architecture/tools.md

use agos_domain::{
    ContentBlock, EventPayload, LogicalHistory, Message, MessageId, MessageSource, Provenance,
    ToolCallId,
};
use agos_model::{StableMarker, TOOL_UNAVAILABLE_MARKER, TailBlock, TailBlockKind};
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

/// Collect tool-name references from messages/events in a logical history.
pub fn collect_tool_references(history: &LogicalHistory) -> Vec<ToolReference> {
    let mut refs = Vec::new();
    for message in history.iter_messages() {
        collect_message_references(message, &mut refs);
    }
    for event in history.iter_events() {
        match &event.payload {
            EventPayload::ToolCallStarted(payload) if !payload.tool_name.is_empty() => {
                refs.push(ToolReference {
                    tool_name: payload.tool_name.clone(),
                    kind: ToolReferenceKind::ToolCallStarted,
                    message_id: Some(payload.reply_message_id.clone()),
                    call_id: Some(payload.call_id.clone()),
                    source: None,
                });
            }
            EventPayload::JobStarted(payload) if !payload.tool_name.is_empty() => {
                refs.push(ToolReference {
                    tool_name: payload.tool_name.clone(),
                    kind: ToolReferenceKind::JobStarted,
                    message_id: Some(payload.reply_message_id.clone()),
                    call_id: Some(payload.job_id.clone()),
                    source: None,
                });
            }
            _ => {}
        }
    }
    refs.sort_by_key(ToolReference::sort_key);
    refs.dedup();
    refs
}

fn collect_message_references(message: &Message, refs: &mut Vec<ToolReference>) {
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

/// Render the deterministic `<agos_tool_unavailable>` notice content.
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

/// Compute the deterministic tool unavailable `Notice` tail block, if any.
///
/// Returns `None` when every referenced tool is registered or no tools were
/// referenced. The same name changing waitability does not trigger a notice.
pub fn tool_unavailable_notice(
    references: &[ToolReference],
    is_available: impl Fn(&str) -> bool,
) -> Option<TailBlock> {
    let missing = missing_tool_names(references, is_available);
    if missing.is_empty() {
        return None;
    }
    let content = tool_unavailable_content(references, &missing);
    Some(TailBlock {
        kind: TailBlockKind::Notice,
        provenance: Provenance::System,
        marker: StableMarker::from(TOOL_UNAVAILABLE_MARKER),
        content,
    })
}

/// Compute the notice from a logical history and availability predicate.
pub fn tool_unavailable_notice_for_history(
    history: &LogicalHistory,
    is_available: impl Fn(&str) -> bool,
) -> Option<TailBlock> {
    let references = collect_tool_references(history);
    tool_unavailable_notice(&references, is_available)
}

/// Combine history references with explicit snapshot/fork-prefix references.
pub fn tool_unavailable_notice_with_extra(
    history: &LogicalHistory,
    extra: &[ToolReference],
    is_available: impl Fn(&str) -> bool,
) -> Option<TailBlock> {
    let mut references = collect_tool_references(history);
    references.extend(extra.iter().cloned());
    references.sort_by_key(ToolReference::sort_key);
    references.dedup();
    tool_unavailable_notice(&references, is_available)
}
