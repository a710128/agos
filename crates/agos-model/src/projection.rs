//! Pure, deterministic projection helpers shared by ModelDriver implementations.
//!
//! Thread only assembles canonical [`ModelInput`](crate::ModelInput) values
//! with annotations. Rendering annotation markers and stable provider-neutral
//! text is a pure projection step owned by this module and invoked by drivers.
//!
//! Spec: docs/architecture/models.md

use agos_domain::{
    ContentBlock, Message, MessageId, MessageSource, Provenance, ThreadId, Timestamp,
};
use std::collections::BTreeSet;

/// Opening tag of the deterministic error-context system annotation.
pub const ERROR_CONTEXT_OPEN_TAG: &str = "<agos_error_context>";
/// Closing tag of the deterministic error-context system annotation.
pub const ERROR_CONTEXT_CLOSE_TAG: &str = "</agos_error_context>";
/// Opening tag of the deterministic tool-unavailable system annotation.
pub const TOOL_UNAVAILABLE_OPEN_TAG: &str = "<agos_tool_unavailable>";
/// Closing tag of the deterministic tool-unavailable system annotation.
pub const TOOL_UNAVAILABLE_CLOSE_TAG: &str = "</agos_tool_unavailable>";
/// Opening tag of the stable memory-context projection marker.
pub const MEMORY_CONTEXT_OPEN_TAG: &str = "<agos_memory_context>";
/// Closing tag of the stable memory-context projection marker.
pub const MEMORY_CONTEXT_CLOSE_TAG: &str = "</agos_memory_context>";
/// Opening tag of the stable memory-change projection marker.
pub const MEMORY_CHANGE_OPEN_TAG: &str = "<agos_memory_change>";
/// Closing tag of the stable memory-change projection marker.
pub const MEMORY_CHANGE_CLOSE_TAG: &str = "</agos_memory_change>";
/// Message portion of the deterministic tool-unavailable annotation.
pub const TOOL_UNAVAILABLE_MESSAGE: &str = "Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.";

const TOOL_UNAVAILABLE_MESSAGE_ID: &str = "msg_00000000-0000-7000-8000-000000000001";
const FALLBACK_THREAD_ID: &str = "thr_00000000-0000-7000-8000-000000000000";

/// Deterministic synthetic-input marker kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyntheticMarker {
    /// Background shell / job synthetic notification.
    Shell,
    /// Subagent notification or result.
    Subagent,
    /// Restart-continuation system notice.
    Restart,
}

impl SyntheticMarker {
    /// Stable opening tag for this synthetic marker.
    pub const fn open_tag(self) -> &'static str {
        match self {
            Self::Shell => "<shell>",
            Self::Subagent => "<subagent>",
            Self::Restart => "<agos_restart>",
        }
    }

    /// Stable closing tag for this synthetic marker.
    pub const fn close_tag(self) -> &'static str {
        match self {
            Self::Shell => "</shell>",
            Self::Subagent => "</subagent>",
            Self::Restart => "</agos_restart>",
        }
    }
}

/// A pure projection annotation associated with canonical input messages.
///
/// Annotations never modify canonical thread history. They describe how the
/// model projection renders an attached system/memory/synthetic note or tail
/// system annotation on one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelAnnotation {
    /// Persisted terminal error rendered as `<agos_error_context>` appended to
    /// the target user message's model projection.
    ErrorContext {
        /// Canonical user message receiving the error-context system block.
        target_message_id: MessageId,
        /// Machine-readable failure code.
        agos_code: String,
        /// Human-readable failure message.
        message: String,
    },
    /// Memory-context block rendered as a stable `<agos_memory_context>` marker
    /// appended to the target message's projection.
    MemoryContext {
        /// Canonical message receiving the memory-context block.
        target_message_id: MessageId,
        /// Memory-context body text.
        body: String,
    },
    /// Memory-change block rendered as a stable `<agos_memory_change>` marker
    /// appended to the target message's projection.
    MemoryChange {
        /// Canonical message receiving the memory-change block.
        target_message_id: MessageId,
        /// Memory-change body text.
        body: String,
    },
    /// Synthetic input rendered with a stable marker appended to the target
    /// message's projection while retaining non-user provenance.
    Synthetic {
        /// Canonical message receiving the marked synthetic note.
        target_message_id: MessageId,
        /// Stable synthetic marker kind.
        marker: SyntheticMarker,
        /// Synthetic body text.
        body: String,
    },
    /// Tail system annotation listing tools referenced in history but absent
    /// from the current registry; rendered once after all canonical messages.
    ToolUnavailable {
        /// Missing tool names; the renderer sorts and deduplicates them.
        tools: Vec<String>,
    },
    /// Tail system note appended after all canonical messages.
    SystemNote {
        /// Deterministic system note text.
        text: String,
    },
}

impl ModelAnnotation {
    /// Construct an error-context annotation for `target_message_id`.
    pub fn error_context(
        target_message_id: MessageId,
        agos_code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::ErrorContext {
            target_message_id,
            agos_code: agos_code.into(),
            message: message.into(),
        }
    }

    /// Construct a memory-context annotation for `target_message_id`.
    pub fn memory_context(target_message_id: MessageId, body: impl Into<String>) -> Self {
        Self::MemoryContext {
            target_message_id,
            body: body.into(),
        }
    }

    /// Construct a memory-change annotation for `target_message_id`.
    pub fn memory_change(target_message_id: MessageId, body: impl Into<String>) -> Self {
        Self::MemoryChange {
            target_message_id,
            body: body.into(),
        }
    }

    /// Construct a synthetic annotation for `target_message_id`.
    pub fn synthetic(
        target_message_id: MessageId,
        marker: SyntheticMarker,
        body: impl Into<String>,
    ) -> Self {
        Self::Synthetic {
            target_message_id,
            marker,
            body: body.into(),
        }
    }

    /// Construct a tail tool-unavailable annotation.
    pub fn tool_unavailable<I, S>(tools: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::ToolUnavailable {
            tools: tools.into_iter().map(Into::into).collect(),
        }
    }

    /// Construct a tail system note annotation.
    pub fn system_note(text: impl Into<String>) -> Self {
        Self::SystemNote { text: text.into() }
    }
}

/// Render the deterministic `<agos_error_context>` marker.
///
/// The JSON object uses a fixed key order (`agos_code`, `message`,
/// `retryable`) and compact deterministic escaping; persisted terminal errors
/// are always non-retryable.
pub fn render_error_context(agos_code: &str, message: &str) -> String {
    let code = serde_json::to_string(agos_code).expect("serializing a string cannot fail");
    let message = serde_json::to_string(message).expect("serializing a string cannot fail");
    format!(
        "{ERROR_CONTEXT_OPEN_TAG}{{\"agos_code\":{code},\"message\":{message},\"retryable\":false}}{ERROR_CONTEXT_CLOSE_TAG}"
    )
}

/// Render the deterministic `<agos_tool_unavailable>` tail marker.
///
/// Missing tool names are deduplicated and sorted by UTF-8 code unit order.
/// Returns `None` when no tools are missing so callers never emit an empty
/// notice.
pub fn render_tool_unavailable_notice<S: AsRef<str>>(tools: &[S]) -> Option<String> {
    let mut names: Vec<&str> = tools.iter().map(AsRef::as_ref).collect();
    names.sort_unstable();
    names.dedup();
    if names.is_empty() {
        return None;
    }
    let tools_json =
        serde_json::to_string(&names).expect("serializing a list of strings cannot fail");
    let message_json = serde_json::to_string(TOOL_UNAVAILABLE_MESSAGE)
        .expect("serializing a fixed string cannot fail");
    Some(format!(
        "{TOOL_UNAVAILABLE_OPEN_TAG}{{\"message\":{message_json},\"tools\":{tools_json}}}{TOOL_UNAVAILABLE_CLOSE_TAG}"
    ))
}

/// Render a stable memory-context marker body.
pub fn render_memory_context(body: &str) -> String {
    format!("{MEMORY_CONTEXT_OPEN_TAG}{body}{MEMORY_CONTEXT_CLOSE_TAG}")
}

/// Render a stable memory-change marker body.
pub fn render_memory_change(body: &str) -> String {
    format!("{MEMORY_CHANGE_OPEN_TAG}{body}{MEMORY_CHANGE_CLOSE_TAG}")
}

/// Render a stable synthetic marker body.
pub fn render_synthetic_marker(marker: SyntheticMarker, body: &str) -> String {
    format!("{}{body}{}", marker.open_tag(), marker.close_tag())
}

/// Project canonical messages plus annotations into the deterministic model
/// message view.
///
/// Rules:
/// - canonical message order, content, source, and provenance are unchanged;
/// - targeted annotations append blocks only in the returned projection copy;
/// - tool-unavailable names from all such annotations are merged, deduplicated,
///   and rendered as one tail system message after all canonical messages;
/// - tail system notes follow in annotation order;
/// - message IDs and timestamps never enter rendered markers or tail text.
pub fn project_messages(messages: &[Message], annotations: &[ModelAnnotation]) -> Vec<Message> {
    let mut projected = messages.to_vec();
    let mut missing_tools: BTreeSet<String> = BTreeSet::new();
    let mut tail_system_notes: Vec<String> = Vec::new();

    for annotation in annotations {
        match annotation {
            ModelAnnotation::ErrorContext {
                target_message_id,
                agos_code,
                message,
            } => append_block(
                &mut projected,
                target_message_id,
                ContentBlock::text(render_error_context(agos_code, message), Provenance::System),
            ),
            ModelAnnotation::MemoryContext {
                target_message_id,
                body,
            } => append_block(
                &mut projected,
                target_message_id,
                ContentBlock::text(render_memory_context(body), Provenance::Memory),
            ),
            ModelAnnotation::MemoryChange {
                target_message_id,
                body,
            } => append_block(
                &mut projected,
                target_message_id,
                ContentBlock::text(render_memory_change(body), Provenance::Memory),
            ),
            ModelAnnotation::Synthetic {
                target_message_id,
                marker,
                body,
            } => append_block(
                &mut projected,
                target_message_id,
                ContentBlock::text(render_synthetic_marker(*marker, body), Provenance::System),
            ),
            ModelAnnotation::ToolUnavailable { tools } => {
                missing_tools.extend(tools.iter().cloned());
            }
            ModelAnnotation::SystemNote { text } => tail_system_notes.push(text.clone()),
        }
    }

    let thread_id = messages
        .first()
        .map(|message| message.thread_id().clone())
        .unwrap_or_else(|| {
            ThreadId::parse(FALLBACK_THREAD_ID).expect("fixed fallback thread id is valid")
        });
    if !missing_tools.is_empty() {
        let names: Vec<String> = missing_tools.into_iter().collect();
        if let Some(text) = render_tool_unavailable_notice(&names) {
            projected.push(tail_system_message(
                thread_id.clone(),
                text,
                "agos_tool_unavailable",
            ));
        }
    }
    for (index, text) in tail_system_notes.into_iter().enumerate() {
        projected.push(tail_system_message(
            thread_id.clone(),
            text,
            &format!("agos_system_note_{index}"),
        ));
    }
    projected
}

fn append_block(projected: &mut [Message], target_message_id: &MessageId, block: ContentBlock) {
    let Some(message) = projected
        .iter_mut()
        .find(|message| message.id() == target_message_id)
    else {
        return;
    };
    let mut content = message.content().to_vec();
    content.push(block);
    *message = Message::from_parts(
        message.id().clone(),
        message.thread_id().clone(),
        message.item_type(),
        message.source().clone(),
        content,
        message.wake(),
        message.dedup_key().to_owned(),
        message.metadata().map(str::to_owned),
        message.created_at(),
    );
}

fn tail_system_message(thread_id: ThreadId, text: String, dedup_key: &str) -> Message {
    let id = MessageId::parse(TOOL_UNAVAILABLE_MESSAGE_ID)
        .expect("fixed projection message id is valid");
    Message::new(
        id,
        thread_id,
        MessageSource::System,
        vec![ContentBlock::text(text, Provenance::System)],
        false,
        dedup_key,
        Timestamp::from_unix_millis(0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::MessageItemType;

    fn message_id() -> MessageId {
        MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("message id")
    }

    fn thread_id() -> ThreadId {
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id")
    }

    fn user_message() -> Message {
        Message::from_parts(
            message_id(),
            thread_id(),
            Some(MessageItemType::User),
            MessageSource::User,
            vec![ContentBlock::text("hello", Provenance::User)],
            true,
            "dedup",
            None,
            Timestamp::from_unix_millis(7),
        )
    }

    #[test]
    fn inv_model_3_error_context_and_tool_notice_render_deterministically() {
        // INV-MODEL-3: stable markers, fixed JSON key order, deterministic
        // sorting/deduplication, and canonical input is never mutated.
        let canonical = vec![user_message()];
        let annotations = [
            ModelAnnotation::error_context(message_id(), "bad\"code", "line1\nline2"),
            ModelAnnotation::tool_unavailable(["zeta", "alpha", "alpha"]),
        ];
        let projected = project_messages(&canonical, &annotations);
        assert_eq!(canonical.len(), 1);
        assert_eq!(canonical[0].content().len(), 1);

        assert_eq!(projected.len(), 2);
        assert_eq!(projected[0].id(), &message_id());
        assert_eq!(projected[0].content().len(), 2);
        let rendered = projected[0].content()[1].text_content().expect("text");
        assert_eq!(
            render_error_context("bad\"code", "line1\nline2"),
            "<agos_error_context>{\"agos_code\":\"bad\\\"code\",\"message\":\"line1\\nline2\",\"retryable\":false}</agos_error_context>"
        );
        assert_eq!(rendered, render_error_context("bad\"code", "line1\nline2"));
        assert_eq!(projected[0].content()[1].provenance(), &Provenance::System);

        let tail = &projected[1];
        assert_eq!(tail.source(), &MessageSource::System);
        assert_eq!(
            tail.content()[0].text_content(),
            Some(
                "<agos_tool_unavailable>{\"message\":\"Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.\",\"tools\":[\"alpha\",\"zeta\"]}</agos_tool_unavailable>"
            )
        );
        assert_eq!(tail.content()[0].provenance(), &Provenance::System);

        // Repeated projection is byte-for-byte identical and empty lists are silent.
        assert_eq!(projected, project_messages(&canonical, &annotations));
        assert_eq!(render_tool_unavailable_notice::<&str>(&[]), None);
        assert_eq!(project_messages(&canonical, &[]), canonical);
    }

    #[test]
    fn inv_model_3_memory_and_synthetic_markers_are_stable_and_preserve_provenance() {
        // INV-MODEL-3: memory/synthetic projection uses explicit stable markers
        // and retains memory/system provenance.
        assert_eq!(
            render_memory_context("{\"index\":[]}"),
            "<agos_memory_context>{\"index\":[]}</agos_memory_context>"
        );
        assert_eq!(
            render_memory_change("{\"rev\":2}"),
            "<agos_memory_change>{\"rev\":2}</agos_memory_change>"
        );
        assert_eq!(
            render_synthetic_marker(SyntheticMarker::Shell, "ok"),
            "<shell>ok</shell>"
        );
        assert_eq!(
            render_synthetic_marker(SyntheticMarker::Subagent, "done"),
            "<subagent>done</subagent>"
        );
        let canonical = vec![user_message()];
        let annotations = [
            ModelAnnotation::memory_context(message_id(), "ctx"),
            ModelAnnotation::memory_change(message_id(), "chg"),
            ModelAnnotation::synthetic(message_id(), SyntheticMarker::Restart, "resume"),
        ];
        let projected = project_messages(&canonical, &annotations);
        let blocks = projected[0].content();
        assert_eq!(blocks.len(), 4);
        assert_eq!(blocks[1].provenance(), &Provenance::Memory);
        assert_eq!(blocks[2].provenance(), &Provenance::Memory);
        assert_eq!(blocks[3].provenance(), &Provenance::System);
        assert_eq!(
            blocks[3].text_content(),
            Some("<agos_restart>resume</agos_restart>")
        );
    }
}
