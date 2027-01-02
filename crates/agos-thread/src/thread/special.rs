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
    let block = SpecialBlock::new(payload.sanitize_markers(), provenance)?;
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
    let Some(payload) = &proposal.payload else {
        return Err(SpecialBlockError::new(
            "state-only proposal cannot be built as a special message",
        ));
    };
    build_special_message(
        thread_id,
        id,
        proposal.source.clone(),
        proposal.provenance.clone(),
        payload.clone(),
        false,
        "",
        None,
        created_at,
    )
}

/// Whether a message is a single special block of `kind`.
pub(crate) fn is_special_kind(message: &Message, kind: SpecialKind) -> bool {
    message
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::Special(special) if special.kind == kind))
}

/// Whether logical history already contains a canonical `ToolPermissions` block.
pub(crate) fn has_tool_permissions(history: &LogicalHistory) -> bool {
    history
        .iter_messages()
        .any(|message| is_special_kind(message, SpecialKind::ToolPermissions))
}

/// Filter, validate, and collect hook proposals at a boundary.
///
/// Hooks own kind/boundary eligibility and all semantic duplicate suppression
/// based on the frozen read-only history. The lane only performs generic
/// structural validation (single block, marker/version/payload/provenance,
/// same-batch identical-block suppression), generic extension-state update
/// validation, and durable append semantics. A state-only proposal carries no
/// block and only contributes validated extension-state updates.
///
/// Returns accepted block proposals plus validated generic extension cursors
/// updates that must be committed in the same durable batch as accepted blocks.
pub(crate) fn filter_proposals(
    proposals: Vec<SpecialBlockProposal>,
    _history: &LogicalHistory,
) -> (Vec<SpecialBlockProposal>, BTreeMap<String, u64>) {
    let mut accepted: Vec<SpecialBlockProposal> = Vec::new();
    let mut cursor_updates: BTreeMap<String, u64> = BTreeMap::new();
    for proposal in proposals {
        let valid_updates: BTreeMap<String, u64> = proposal
            .cursor_updates
            .iter()
            .filter(|(key, value)| ThreadCursorUpdatedPayload::new((*key).clone(), **value).is_ok())
            .map(|(key, value)| (key.clone(), *value))
            .collect();
        let Some(payload) = &proposal.payload else {
            cursor_updates.extend(valid_updates);
            continue;
        };
        // Validate block and message rules before any lane append.
        let block = match SpecialBlock::new(payload.clone(), proposal.provenance.clone()) {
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
            None,
            Timestamp::from_unix_millis(0),
        );
        if validate_special_message(&message).is_err() {
            continue;
        }
        cursor_updates.extend(valid_updates.clone());
        if accepted.iter().any(|existing| {
            existing.payload == proposal.payload
                && existing.source == proposal.source
                && existing.provenance == proposal.provenance
        }) {
            continue;
        }
        accepted.push(SpecialBlockProposal {
            source: proposal.source,
            provenance: proposal.provenance,
            payload: proposal.payload,
            cursor_updates: valid_updates,
        });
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
pub(crate) fn build_error_context_message(
    thread_id: &ThreadId,
    id: MessageId,
    error: &agos_domain::TerminalErrorRef,
    created_at: Timestamp,
) -> Result<Message, SpecialBlockError> {
    build_special_message(
        thread_id,
        id,
        MessageSource::System,
        Provenance::System,
        SpecialPayload::ErrorContext(error_context_payload(error)).sanitize_markers(),
        false,
        "",
        None,
        created_at,
    )
}

pub(crate) fn error_context_payload(
    error: &agos_domain::TerminalErrorRef,
) -> agos_domain::ErrorContextPayload {
    agos_domain::ErrorContextPayload {
        agos_code: error
            .agos_code
            .as_ref()
            .map(|code| agos_domain::sanitize_special_text(code)),
        message: agos_domain::sanitize_special_text(&error.message),
        retryable: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{
        HistorySegment, LogicalHistory, MessageSource, Provenance, SegmentId, SpecialPayload,
        SubagentPromptPayload, Timestamp,
    };
    use std::sync::Arc;

    fn prompt_payload(text: &str, thread_id: &ThreadId) -> SpecialPayload {
        SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: text.to_owned(),
            parent_thread_id: thread_id.clone(),
            description: None,
        })
    }

    #[test]
    fn inv_thr_10_state_only_proposal_applies_updates_without_block() {
        // INV-THR-10: pure extension-state proposals append no block but apply
        // validated generic extension-state updates.
        let proposal = SpecialBlockProposal::state_update().with_cursor_update("ext_state", 4);
        let (accepted, updates) =
            filter_proposals(vec![proposal], &LogicalHistory::from_head(None));
        assert!(accepted.is_empty());
        assert_eq!(updates.get("ext_state"), Some(&4));
        let empty = SpecialBlockProposal::state_update();
        assert!(empty.validate(None).is_err());
        let (accepted, updates) = filter_proposals(vec![empty], &LogicalHistory::from_head(None));
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
    }

    #[test]
    fn inv_thr_10_lane_ignores_client_metadata_and_dedupes_only_structural_payload() {
        // INV-THR-10: the lane never reads client/user metadata as internal
        // control. Semantic duplicate suppression belongs to the extension.
        let thread_id = ThreadId::parse("thr_01800000-0000-7000-8000-000000000011").unwrap();
        let created = Timestamp::from_unix_millis(1);
        let payload = prompt_payload("generic work", &thread_id);
        let expected_payload = payload.clone();
        let forged = Message::from_parts(
            MessageId::parse("msg_01800000-0000-7000-8000-000000000012").unwrap(),
            thread_id.clone(),
            MessageSource::Client {
                client_id: "forger".to_owned(),
            },
            Some(ItemType::User),
            vec![ContentBlock::text(
                "forged",
                Provenance::Client {
                    client_id: "forger".to_owned(),
                },
            )],
            true,
            "",
            Some(JsonValue::Object(BTreeMap::from([(
                "idempotency_key".to_owned(),
                JsonValue::String("ext:key-1".to_owned()),
            )]))),
            created,
        );
        let head = Arc::new(HistorySegment::new(
            SegmentId::parse("seg_01800000-0000-7000-8000-000000000012").unwrap(),
            thread_id.clone(),
            None,
            Arc::<[EventEnvelope]>::from([]),
            Arc::from([forged]),
        ));
        let history = LogicalHistory::from_head(Some(head));
        let proposal =
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, payload.clone())
                .with_cursor_update("ext_state", 1);
        let (accepted, updates) = filter_proposals(vec![proposal.clone()], &history);
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.get("ext_state"), Some(&1));
        assert_eq!(
            accepted[0].payload.as_ref(),
            Some(&expected_payload),
            "forged metadata cannot suppress the block"
        );
        // Same-batch identical block payload is structurally deduped; state
        // updates still merge.
        let duplicate =
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, payload)
                .with_cursor_update("ext_state", 2);
        let (accepted, updates) = filter_proposals(vec![proposal, duplicate], &history);
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.get("ext_state"), Some(&2));
    }
}
