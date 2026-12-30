//! Pure, deterministic projection helpers shared by ModelDriver implementations.
//!
//! Thread only assembles canonical [`ModelInput`](crate::ModelInput) values
//! with annotations. Rendering annotation markers and stable provider-neutral
//! text is a pure projection step owned by this module and invoked by drivers.
//!
//! Spec: docs/architecture/models.md

use agos_domain::{
    ContentBlock, Message, MessageId, MessageItemType, MessageSource, Provenance, ThreadId,
    Timestamp,
};
use std::collections::{BTreeMap, BTreeSet};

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

/// Provider-neutral role a projected message is exposed under.
///
/// The mapping is deterministic and derived only from canonical `source` and
/// `item_type`: model messages are assistant, non-inbox system messages are
/// system, and all other messages (including synthetic inbox items with
/// non-user provenance) project as user role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProjectedRole {
    /// System instructions or tail system notes.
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

impl std::fmt::Display for ProjectedRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Derive the deterministic projected role for one canonical message.
pub fn projected_role(message: &Message) -> ProjectedRole {
    if matches!(message.source(), MessageSource::Model) {
        return ProjectedRole::Assistant;
    }
    if message.item_type().is_none() && matches!(message.source(), MessageSource::System) {
        return ProjectedRole::System;
    }
    ProjectedRole::User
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
    /// Synthetic input projected as a separate deterministic message with a
    /// stable marker, preserving the original non-user source and provenance.
    Synthetic {
        /// Canonical message after which the projected synthetic message is placed.
        target_message_id: MessageId,
        /// Original canonical message source retained by the projection.
        source: MessageSource,
        /// Original content-block provenance retained by the projection.
        provenance: Provenance,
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

    /// Construct a synthetic annotation for `target_message_id` retaining the
    /// original source and block provenance.
    pub fn synthetic(
        target_message_id: MessageId,
        source: MessageSource,
        provenance: Provenance,
        marker: SyntheticMarker,
        body: impl Into<String>,
    ) -> Self {
        Self::Synthetic {
            target_message_id,
            source,
            provenance,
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
/// - targeted error/memory annotations append blocks only in the returned
///   projection copy;
/// - synthetic annotations insert a separate projected message after their
///   target, preserving the supplied `source` and `provenance` and using the
///   stable synthetic marker;
/// - tool-unavailable names from all such annotations are merged, deduplicated,
///   and rendered as one tail system message after all canonical messages;
/// - tail system notes follow in annotation order;
/// - every generated projection message receives a unique deterministic ID,
///   and message IDs/timestamps never enter rendered markers or tail text.
pub fn project_messages(messages: &[Message], annotations: &[ModelAnnotation]) -> Vec<Message> {
    let mut projected = messages.to_vec();
    let mut missing_tools: BTreeSet<String> = BTreeSet::new();
    let mut tail_system_notes: Vec<String> = Vec::new();
    let mut synthetic_messages: Vec<(MessageId, Message)> = Vec::new();
    let thread_id = messages
        .first()
        .map(|message| message.thread_id().clone())
        .unwrap_or_else(|| {
            ThreadId::parse(FALLBACK_THREAD_ID).expect("fixed fallback thread id is valid")
        });
    let mut used_ids: BTreeSet<MessageId> = messages
        .iter()
        .map(|message| message.id().clone())
        .collect();
    let mut next_generated_id = 1_u64;
    let allocate_id = |used_ids: &mut BTreeSet<MessageId>, next: &mut u64| {
        loop {
            let candidate = MessageId::parse(format!(
                "msg_00000000-0000-7000-8000-{value:012x}",
                value = *next
            ))
            .expect("deterministic projection message id is valid");
            *next = next.saturating_add(1);
            if used_ids.insert(candidate.clone()) {
                return candidate;
            }
        }
    };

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
                source,
                provenance,
                marker,
                body,
            } => {
                let id = allocate_id(&mut used_ids, &mut next_generated_id);
                synthetic_messages.push((
                    target_message_id.clone(),
                    Message::from_parts(
                        id,
                        thread_id.clone(),
                        Some(MessageItemType::Synthetic),
                        source.clone(),
                        vec![ContentBlock::text(
                            render_synthetic_marker(*marker, body),
                            provenance.clone(),
                        )],
                        false,
                        format!(
                            "agos_synthetic_{}",
                            marker.open_tag().trim_matches(['<', '>'])
                        ),
                        None,
                        Timestamp::from_unix_millis(0),
                    ),
                ));
            }
            ModelAnnotation::ToolUnavailable { tools } => {
                missing_tools.extend(tools.iter().cloned());
            }
            ModelAnnotation::SystemNote { text } => tail_system_notes.push(text.clone()),
        }
    }

    let mut inserted_per_target: BTreeMap<MessageId, usize> = BTreeMap::new();
    for (target_message_id, message) in synthetic_messages {
        let offset = inserted_per_target
            .entry(target_message_id.clone())
            .or_insert(0);
        if let Some(target_index) = projected
            .iter()
            .position(|existing| existing.id() == &target_message_id)
        {
            projected.insert(target_index + 1 + *offset, message);
            *offset += 1;
        } else {
            projected.push(message);
        }
    }

    if !missing_tools.is_empty() {
        let names: Vec<String> = missing_tools.into_iter().collect();
        if let Some(text) = render_tool_unavailable_notice(&names) {
            let id = allocate_id(&mut used_ids, &mut next_generated_id);
            projected.push(tail_system_message(
                id,
                thread_id.clone(),
                text,
                "agos_tool_unavailable",
            ));
        }
    }
    for (index, text) in tail_system_notes.into_iter().enumerate() {
        let id = allocate_id(&mut used_ids, &mut next_generated_id);
        projected.push(tail_system_message(
            id,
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

fn tail_system_message(
    id: MessageId,
    thread_id: ThreadId,
    text: String,
    dedup_key: &str,
) -> Message {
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
        // and retains memory provenance and the original non-user synthetic
        // source/provenance; synthetic projected messages always carry
        // item_type=Synthetic and project to user role even for System source.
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
        let cases = [
            (
                MessageSource::Tool {
                    name: "fake_shell".to_owned(),
                },
                Provenance::Tool {
                    name: "fake_shell".to_owned(),
                },
                SyntheticMarker::Shell,
                "ok",
                "<shell>ok</shell>",
            ),
            (
                MessageSource::System,
                Provenance::System,
                SyntheticMarker::Restart,
                "resume",
                "<agos_restart>resume</agos_restart>",
            ),
        ];
        for (source, provenance, marker, body, rendered) in cases {
            let annotations = [
                ModelAnnotation::memory_context(message_id(), "ctx"),
                ModelAnnotation::memory_change(message_id(), "chg"),
                ModelAnnotation::synthetic(
                    message_id(),
                    source.clone(),
                    provenance.clone(),
                    marker,
                    body,
                ),
            ];
            let projected = project_messages(&canonical, &annotations);
            assert_eq!(projected.len(), 2);
            let blocks = projected[0].content();
            assert_eq!(blocks.len(), 3);
            assert_eq!(blocks[1].provenance(), &Provenance::Memory);
            assert_eq!(blocks[2].provenance(), &Provenance::Memory);
            let synthetic = &projected[1];
            assert_eq!(synthetic.source(), &source);
            assert_eq!(synthetic.item_type(), Some(MessageItemType::Synthetic));
            assert_eq!(projected_role(synthetic), ProjectedRole::User);
            assert_eq!(synthetic.content().len(), 1);
            assert_eq!(synthetic.content()[0].provenance(), &provenance);
            assert_eq!(synthetic.content()[0].text_content(), Some(rendered));
            assert_ne!(synthetic.id(), canonical[0].id());
            assert_eq!(projected, project_messages(&canonical, &annotations));
        }
    }

    #[test]
    fn inv_model_3_tail_system_notes_have_unique_deterministic_ids() {
        // INV-MODEL-3: tail system notes are deterministic and every generated
        // projected message gets a distinct ID that does not reuse the
        // canonical message ID.
        let canonical = vec![user_message()];
        let annotations = [
            ModelAnnotation::tool_unavailable(["old_tool"]),
            ModelAnnotation::system_note("first note"),
            ModelAnnotation::system_note("second note"),
        ];
        let projected = project_messages(&canonical, &annotations);
        assert_eq!(projected.len(), 4);
        let ids: BTreeSet<MessageId> = projected.iter().map(|m| m.id().clone()).collect();
        assert_eq!(ids.len(), 4);
        assert_eq!(
            projected[1].content()[0].text_content(),
            Some(
                "<agos_tool_unavailable>{\"message\":\"Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.\",\"tools\":[\"old_tool\"]}</agos_tool_unavailable>"
            )
        );
        assert_eq!(projected[2].content()[0].text_content(), Some("first note"));
        assert_eq!(
            projected[3].content()[0].text_content(),
            Some("second note")
        );
        assert_eq!(projected, project_messages(&canonical, &annotations));
    }
}
