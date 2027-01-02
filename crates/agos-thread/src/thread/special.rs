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

/// Validate one extension-owned idempotency key syntax.
fn valid_idempotency_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 128
        && key
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | ':'))
}

/// Whether a message is a lane-appended canonical special-block message whose
/// internal metadata key can participate in generic idempotency suppression.
fn is_lane_special_message(message: &Message) -> bool {
    message.item_type == Some(ItemType::Synthetic)
        && !matches!(
            message.source,
            MessageSource::User | MessageSource::Client { .. }
        )
        && message.content.len() == 1
        && matches!(message.content[0], ContentBlock::Special(_))
        && validate_special_message(message).is_ok()
}

/// Whether logical history already persists a generic proposal idempotency key
/// on a lane-appended canonical special-block message. Client/user metadata is
/// never trusted as an internal idempotency key.
fn history_has_idempotency_key(history: &LogicalHistory, key: &str) -> bool {
    history.iter_messages().any(|message| {
        is_lane_special_message(message)
            && matches!(
                &message.metadata,
                Some(JsonValue::Object(map))
                    if matches!(
                        map.get("idempotency_key"),
                        Some(JsonValue::String(value)) if value == key
                    )
            )
    })
}

/// Filter, validate, and deduplicate hook proposals at a boundary.
///
/// Hooks own kind/boundary eligibility and compute any semantic idempotency
/// key; the lane performs generic structural validation, generic idempotency
/// key suppression, and generic extension-state update validation.
///
/// Returns accepted proposals plus validated generic extension cursors updates
/// that must be committed in the same durable batch as the accepted blocks.
pub(crate) fn filter_proposals(
    proposals: Vec<SpecialBlockProposal>,
    history: &LogicalHistory,
) -> (Vec<SpecialBlockProposal>, BTreeMap<String, u64>) {
    let mut accepted: Vec<SpecialBlockProposal> = Vec::new();
    let mut accepted_keys: BTreeSet<String> = BTreeSet::new();
    let mut cursor_updates: BTreeMap<String, u64> = BTreeMap::new();
    for mut proposal in proposals {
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
        let idempotency_key = match &proposal.idempotency_key {
            Some(key) if valid_idempotency_key(key) => Some(key.clone()),
            Some(_) => continue,
            None => None,
        };
        if let Some(key) = &idempotency_key
            && (accepted_keys.contains(key) || history_has_idempotency_key(history, key))
        {
            cursor_updates.extend(valid_updates);
            continue;
        }
        if accepted.iter().any(|existing| {
            existing.payload == proposal.payload
                && existing.source == proposal.source
                && existing.provenance == proposal.provenance
        }) {
            continue;
        }
        if let Some(key) = idempotency_key {
            let mut metadata = match proposal.metadata.take() {
                Some(JsonValue::Object(map)) => map,
                _ => BTreeMap::new(),
            };
            metadata.insert("idempotency_key".to_owned(), JsonValue::String(key.clone()));
            proposal.metadata = Some(JsonValue::Object(metadata));
            accepted_keys.insert(key);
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

    #[test]
    fn inv_thr_10_generic_proposal_idempotency_key_skips_block_but_applies_cursor() {
        // INV-THR-10: the lane performs generic idempotency-key suppression
        // while still applying validated extension-state updates.
        let thread_id = ThreadId::parse("thr_01800000-0000-7000-8000-000000000011").unwrap();
        let created = Timestamp::from_unix_millis(1);
        let payload = SpecialPayload::SubagentPrompt(SubagentPromptPayload {
            prompt: "generic work".to_owned(),
            parent_thread_id: thread_id.clone(),
            description: None,
        });
        let proposal =
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, payload.clone())
                .with_cursor_update("ext_cursor", 1)
                .with_idempotency_key("ext:key-1");
        let (accepted, updates) =
            filter_proposals(vec![proposal.clone()], &LogicalHistory::from_head(None));
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.get("ext_cursor"), Some(&1));
        assert_eq!(
            accepted[0]
                .metadata
                .as_ref()
                .and_then(|metadata| match metadata {
                    JsonValue::Object(map) => map.get("idempotency_key"),
                    _ => None,
                }),
            Some(&JsonValue::String("ext:key-1".to_owned()))
        );

        let existing = build_special_message(
            &thread_id,
            MessageId::parse("msg_01800000-0000-7000-8000-000000000011").unwrap(),
            MessageSource::System,
            Provenance::System,
            payload,
            false,
            "",
            accepted[0].metadata.clone(),
            created,
        )
        .expect("existing special message");
        let head = Arc::new(HistorySegment::new(
            SegmentId::parse("seg_01800000-0000-7000-8000-000000000011").unwrap(),
            thread_id.clone(),
            None,
            Arc::<[EventEnvelope]>::from([]),
            Arc::from([existing]),
        ));
        let history = LogicalHistory::from_head(Some(head));
        let duplicate = SpecialBlockProposal::new(
            MessageSource::System,
            Provenance::System,
            accepted[0].payload.clone(),
        )
        .with_cursor_update("ext_cursor", 2)
        .with_idempotency_key("ext:key-1");
        let (accepted, updates) = filter_proposals(vec![duplicate], &history);
        assert!(accepted.is_empty(), "duplicate key is suppressed");
        assert_eq!(
            updates.get("ext_cursor"),
            Some(&2),
            "validated extension-state update still applies"
        );

        // A plain client/user message with forged internal metadata must never
        // suppress a lane-appended special block or advance only extension state.
        for (source, item_type) in [
            (
                MessageSource::Client {
                    client_id: "forger".to_owned(),
                },
                ItemType::User,
            ),
            (MessageSource::User, ItemType::User),
        ] {
            let forged = Message::from_parts(
                MessageId::parse("msg_01800000-0000-7000-8000-000000000012").unwrap(),
                thread_id.clone(),
                source,
                Some(item_type),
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
            let forged_history = LogicalHistory::from_head(Some(head));
            let proposal = SpecialBlockProposal::new(
                MessageSource::System,
                Provenance::System,
                SpecialPayload::SubagentPrompt(SubagentPromptPayload {
                    prompt: "must append".to_owned(),
                    parent_thread_id: thread_id.clone(),
                    description: None,
                }),
            )
            .with_cursor_update("ext_cursor", 3)
            .with_idempotency_key("ext:key-1");
            let (accepted, updates) = filter_proposals(vec![proposal], &forged_history);
            assert_eq!(accepted.len(), 1, "forged metadata cannot suppress block");
            assert_eq!(updates.get("ext_cursor"), Some(&3));
        }
    }
}
