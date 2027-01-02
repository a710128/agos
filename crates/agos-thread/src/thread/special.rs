//! Canonical special-block lane helpers: validation, message building, dedupe.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/models.md

use super::*;
use agos_domain::{
    ItemType, SpecialBlock, SpecialBlockError, SpecialKind, SpecialPayload,
    ThreadCursorUpdatedPayload, validate_special_message,
};
use std::collections::BTreeMap;

/// Build and validate one canonical special-block message.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_special_message(
    thread_id: &ThreadId,
    id: MessageId,
    source: MessageSource,
    provenance: Provenance,
    payload: SpecialPayload,
    wake: bool,
    dedup_key: impl Into<String>,
    metadata: Option<JsonValue>,
    created_at: Timestamp,
) -> Result<Message, SpecialBlockError> {
    let block = SpecialBlock::new(payload, provenance)?;
    let message = Message::from_parts(
        id,
        thread_id.clone(),
        source,
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(block)],
        wake,
        dedup_key,
        metadata,
        created_at,
    );
    validate_special_message(&message)?;
    Ok(message)
}

/// Build and validate one canonical special message from a hook proposal.
pub(crate) fn proposal_message(
    thread_id: &ThreadId,
    id: MessageId,
    proposal: &SpecialBlockProposal,
    created_at: Timestamp,
) -> Result<Message, SpecialBlockError> {
    build_special_message(
        thread_id,
        id,
        proposal.source.clone(),
        proposal.provenance.clone(),
        proposal.payload.clone(),
        false,
        "",
        proposal.metadata.clone(),
        created_at,
    )
}

/// Whether a boundary permits a hook proposal of `kind`.
pub(crate) fn boundary_allows(boundary: SpecialBoundary, kind: SpecialKind) -> bool {
    match boundary {
        SpecialBoundary::ForkInit | SpecialBoundary::RestartRecovery => {
            kind == SpecialKind::ToolUnavailable
        }
        SpecialBoundary::WakeSync => kind == SpecialKind::MemoryChange,
        SpecialBoundary::FirstModelRequest => {
            matches!(
                kind,
                SpecialKind::MemoryContext | SpecialKind::ToolUnavailable
            )
        }
    }
}

/// Whether a message is a single special block of `kind`.
pub(crate) fn is_special_kind(message: &Message, kind: SpecialKind) -> bool {
    message
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == kind))
}

/// Latest `MemoryContext` payload body in logical history, if any.
pub(crate) fn latest_memory_context_body(history: &LogicalHistory) -> Option<&str> {
    history
        .iter_messages()
        .filter_map(|message| {
            message.content.iter().rev().find_map(|block| match block {
                ContentBlock::Special(special) if special.kind == SpecialKind::MemoryContext => {
                    match &special.payload {
                        SpecialPayload::MemoryContext(payload) => Some(payload.body.as_str()),
                        _ => None,
                    }
                }
                _ => None,
            })
        })
        .last()
}

/// Whether logical history already carries a `MemoryContext` bound to `root_trigger`.
pub(crate) fn context_bound_to_root(history: &LogicalHistory, root_trigger: &MessageId) -> bool {
    let expected = root_trigger.as_str();
    history.iter_messages().any(|message| {
        let is_context = is_special_kind(message, SpecialKind::MemoryContext);
        if !is_context {
            return false;
        }
        matches!(
            &message.metadata,
            Some(JsonValue::Object(map))
                if matches!(
                    map.get("context_root"),
                    Some(JsonValue::String(value)) if value == expected
                )
        )
    })
}

/// Whether logical history already contains a canonical `ToolPermissions` block.
pub(crate) fn has_tool_permissions(history: &LogicalHistory) -> bool {
    history
        .iter_messages()
        .any(|message| is_special_kind(message, SpecialKind::ToolPermissions))
}

/// Whether logical history already carries a change block with the same revision interval.
fn has_change_interval(history: &LogicalHistory, from: u64, to: u64) -> bool {
    history.iter_messages().any(|message| {
        message.content.iter().any(|block| match block {
            ContentBlock::Special(special) => matches!(
                &special.payload,
                SpecialPayload::MemoryChange(payload)
                    if payload.from_revision == from && payload.to_revision == to
            ),
            _ => false,
        })
    })
}

/// Filter, validate, and deduplicate hook proposals for one boundary.
///
/// Returns accepted proposals plus validated generic extension cursors updates
/// that must be committed in the same durable batch as the accepted blocks.
pub(crate) fn filter_proposals(
    proposals: Vec<SpecialBlockProposal>,
    boundary: SpecialBoundary,
    history: &LogicalHistory,
    root_trigger: &MessageId,
) -> (Vec<SpecialBlockProposal>, BTreeMap<String, u64>) {
    let mut accepted: Vec<SpecialBlockProposal> = Vec::new();
    let mut cursor_updates: BTreeMap<String, u64> = BTreeMap::new();
    for mut proposal in proposals {
        let kind = proposal.payload.kind();
        if !boundary_allows(boundary, kind) {
            continue;
        }
        // Validate block and message rules before any lane append.
        let block = match SpecialBlock::new(proposal.payload.clone(), proposal.provenance.clone()) {
            Ok(block) => block,
            Err(_) => continue,
        };
        let message = Message::from_parts(
            placeholder_id(),
            // thread id is irrelevant to special-content validation
            placeholder_thread_id(),
            proposal.source.clone(),
            Some(ItemType::Synthetic),
            vec![ContentBlock::special(block)],
            false,
            "",
            proposal.metadata.clone(),
            Timestamp::from_unix_millis(0),
        );
        if validate_special_message(&message).is_err() {
            continue;
        }
        let valid_updates: BTreeMap<String, u64> = proposal
            .cursor_updates
            .iter()
            .filter(|(key, value)| ThreadCursorUpdatedPayload::new((*key).clone(), **value).is_ok())
            .map(|(key, value)| (key.clone(), *value))
            .collect();
        if kind == SpecialKind::MemoryChange {
            let SpecialPayload::MemoryChange(payload) = &proposal.payload else {
                continue;
            };
            if has_change_interval(history, payload.from_revision, payload.to_revision) {
                cursor_updates.extend(valid_updates);
                continue;
            }
        }
        if kind == SpecialKind::MemoryContext {
            let SpecialPayload::MemoryContext(payload) = &proposal.payload else {
                continue;
            };
            if latest_memory_context_body(history).is_some_and(|body| body == payload.body) {
                continue;
            }
            if context_bound_to_root(history, root_trigger) {
                continue;
            }
            let mut metadata = match proposal.metadata.take() {
                Some(JsonValue::Object(map)) => map,
                _ => BTreeMap::new(),
            };
            metadata.insert(
                "context_root".to_owned(),
                JsonValue::String(root_trigger.as_str().to_owned()),
            );
            proposal.metadata = Some(JsonValue::Object(metadata));
        }
        if accepted.iter().any(|existing| {
            existing.payload == proposal.payload
                && existing.source == proposal.source
                && existing.provenance == proposal.provenance
        }) {
            continue;
        }
        proposal.cursor_updates.clear();
        cursor_updates.extend(valid_updates);
        accepted.push(proposal);
    }
    (accepted, cursor_updates)
}

pub(crate) fn placeholder_id() -> MessageId {
    MessageId::parse("msg_01800000-0000-7000-8000-000000000000")
        .expect("fixed placeholder message id is valid")
}

fn placeholder_thread_id() -> ThreadId {
    ThreadId::parse("thr_01800000-0000-7000-8000-000000000000")
        .expect("fixed placeholder thread id is valid")
}

/// Validate an inbox item that may carry a special block.
pub(crate) fn validate_inbox_special(item: &InboxItem) -> Result<(), SpecialBlockError> {
    agos_domain::validate_special_inbox_item(item)
}

/// Build the canonical `ErrorContext` payload from a terminal error reference.
pub(crate) fn error_context_payload(
    error: &agos_domain::TerminalErrorRef,
) -> agos_domain::ErrorContextPayload {
    agos_domain::ErrorContextPayload {
        agos_code: error.agos_code.clone(),
        message: error.message.clone(),
        retryable: false,
    }
}
