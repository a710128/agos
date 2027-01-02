//! Canonical special-block lane helpers: validation, message building, dedupe.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/models.md

use super::*;
use agos_domain::{
    EventPayload, HookStateEntry, HookStateScope, ItemType, SpecialBlock, SpecialBlockError,
    SpecialKind, SpecialPayload, validate_special_message,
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

/// Resolve the effective root trigger used by RootTurn-scope state.
///
/// A normal root keeps its trigger message id. When the root trigger is a
/// synthetic `RestartNotice`, the most recent `turn.resumed` event identifies
/// the effective original trigger of the resumed root turn.
pub(crate) fn effective_root_trigger(
    history: &LogicalHistory,
    root_trigger: &MessageId,
    root_is_restart: bool,
) -> MessageId {
    let is_restart = root_is_restart
        || history.iter_messages().any(|message| {
            &message.id == root_trigger
                && message.content.iter().any(|block| {
                    matches!(
                        block,
                        ContentBlock::Special(special)
                            if special.kind == SpecialKind::RestartNotice
                    )
                })
        });
    if !is_restart {
        return root_trigger.clone();
    }
    history
        .iter_events()
        .filter_map(|event| match &event.payload {
            EventPayload::TurnResumed(payload) => Some(payload.trigger_message_id.clone()),
            _ => None,
        })
        .last()
        .unwrap_or_else(|| root_trigger.clone())
}

/// Filter, validate, and collect hook proposals at a boundary.
///
/// Hooks own kind/boundary eligibility and all semantic duplicate suppression
/// via their existing hook state and frozen read-only history. The lane only
/// performs generic structural validation (single block, marker/version/payload/
/// provenance, same-batch identical-block suppression), validates hook-state
/// scope/key/value entries, and collects state updates for the same durable
/// batch. A state-only proposal carries no block and only contributes state.
///
/// Scope target rules are strict: `Thread` is always allowed; `RootTurn` is
/// allowed only for the current/effective root trigger (never a placeholder or
/// an arbitrary historical id); `Message` is allowed only for a message already
/// in the frozen logical history or delivered in this batch; ThreadInit/ForkInit
/// pass `root_trigger = None` and therefore allow Thread scope only. Any invalid
/// entry rejects the whole proposal.
///
/// Returns accepted block proposals plus validated hook-state updates that must
/// be committed in the same durable batch as accepted blocks.
pub(crate) fn filter_proposals(
    proposals: Vec<SpecialBlockProposal>,
    history: &LogicalHistory,
    root_trigger: Option<&MessageId>,
    delivered_message_ids: &[MessageId],
) -> (Vec<SpecialBlockProposal>, Vec<HookStateEntry>) {
    let mut accepted: Vec<SpecialBlockProposal> = Vec::new();
    let mut state_updates: BTreeMap<(HookStateScope, String), JsonValue> = BTreeMap::new();
    let placeholder = placeholder_id();
    for proposal in proposals {
        let state_scope_valid = proposal.state_updates.iter().all(|entry| {
            if entry.validate().is_err() {
                return false;
            }
            match &entry.scope {
                HookStateScope::Thread => true,
                HookStateScope::RootTurn { trigger_message_id } => {
                    root_trigger.is_some_and(|root| trigger_message_id == root)
                        && trigger_message_id != &placeholder
                        && (delivered_message_ids.contains(trigger_message_id)
                            || history
                                .iter_messages()
                                .any(|message| &message.id == trigger_message_id))
                }
                HookStateScope::Message { message_id } => {
                    root_trigger.is_some()
                        && message_id != &placeholder
                        && (delivered_message_ids.contains(message_id)
                            || history
                                .iter_messages()
                                .any(|message| &message.id == message_id))
                }
            }
        });
        if !state_scope_valid {
            continue;
        }
        if let Some(payload) = &proposal.payload {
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
        } else if proposal.state_updates.is_empty() {
            continue;
        }
        // Validation passed for the whole proposal: collect its state updates
        // deterministically (later entries win) before structural block dedupe.
        for entry in &proposal.state_updates {
            state_updates.insert(
                (entry.scope.clone(), entry.key.clone()),
                entry.value.clone(),
            );
        }
        let Some(payload) = proposal.payload else {
            continue;
        };
        if accepted.iter().any(|existing| {
            existing.payload.as_ref() == Some(&payload)
                && existing.source == proposal.source
                && existing.provenance == proposal.provenance
        }) {
            continue;
        }
        accepted.push(SpecialBlockProposal {
            source: proposal.source,
            provenance: proposal.provenance,
            payload: Some(payload),
            state_updates: Vec::new(),
        });
    }
    let state_updates = state_updates
        .into_iter()
        .map(|((scope, key), value)| HookStateEntry { scope, key, value })
        .collect();
    (accepted, state_updates)
}

pub(crate) fn placeholder_id() -> MessageId {
    MessageId::parse("msg_01800000-0000-7000-8000-000000000000")
        .expect("fixed placeholder message id is valid")
}

fn placeholder_thread_id() -> ThreadId {
    ThreadId::parse("thr_01800000-0000-7000-8000-000000000000")
        .expect("fixed placeholder thread id is valid")
}

/// Message-scope hook-state key recording that ErrorContext was attached to a user message.
pub(crate) const ERROR_CONTEXT_STATE_KEY: &str = "thread.error_context";

/// Build the Message-scope state entry for one attached ErrorContext block.
pub(crate) fn error_context_state_entry(
    user_message_id: &MessageId,
    context_message_id: &MessageId,
) -> Result<HookStateEntry, SpecialBlockError> {
    let key = "block_message_id";
    let mut map = BTreeMap::new();
    map.insert(
        key.to_owned(),
        JsonValue::String(context_message_id.as_str().to_owned()),
    );
    map.insert(
        "status".to_owned(),
        JsonValue::String("attached".to_owned()),
    );
    HookStateEntry::new(
        HookStateScope::Message {
            message_id: user_message_id.clone(),
        },
        ERROR_CONTEXT_STATE_KEY,
        JsonValue::Object(map),
    )
    .map_err(SpecialBlockError::new)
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
        // INV-THR-10: pure hook-state proposals append no block but apply
        // validated scoped state updates.
        let root = MessageId::parse("msg_01800000-0000-7000-8000-000000000010").unwrap();
        let entry = HookStateEntry::new(
            HookStateScope::Thread,
            "ext.state",
            agos_domain::JsonValue::Unsigned(4),
        )
        .expect("state entry");
        let proposal = SpecialBlockProposal::state_update().with_state_update(entry);
        let delivered = [root.clone()];
        let (accepted, updates) = filter_proposals(
            vec![proposal],
            &LogicalHistory::from_head(None),
            Some(&root),
            &delivered,
        );
        assert!(accepted.is_empty());
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].key, "ext.state");
        let empty = SpecialBlockProposal::state_update();
        assert!(empty.validate(None).is_err());
        let (accepted, updates) = filter_proposals(
            vec![empty],
            &LogicalHistory::from_head(None),
            Some(&root),
            &delivered,
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
    }

    #[test]
    fn inv_thr_10_thread_only_scope_rejects_root_turn_and_message_updates() {
        // INV-THR-10 / INV-PERS-12: ThreadInit/ForkInit proposals may only
        // update Thread-scope state; RootTurn/Message scope is rejected.
        let root = MessageId::parse("msg_01800000-0000-7000-8000-000000000010").unwrap();
        let msg = MessageId::parse("msg_01800000-0000-7000-8000-000000000011").unwrap();
        let history = LogicalHistory::from_head(Some(Arc::new(HistorySegment::new(
            SegmentId::parse("seg_01800000-0000-7000-8000-000000000012").unwrap(),
            ThreadId::parse("thr_01800000-0000-7000-8000-000000000011").unwrap(),
            None,
            Arc::<[EventEnvelope]>::from([]),
            Arc::from([Message::from_parts(
                msg.clone(),
                ThreadId::parse("thr_01800000-0000-7000-8000-000000000011").unwrap(),
                MessageSource::User,
                Some(ItemType::User),
                vec![ContentBlock::text("trigger", Provenance::User)],
                true,
                "",
                None,
                Timestamp::from_unix_millis(1),
            )]),
        ))));
        let thread_id = ThreadId::parse("thr_01800000-0000-7000-8000-000000000011").unwrap();
        for entry in [
            HookStateEntry::new(
                HookStateScope::RootTurn {
                    trigger_message_id: root.clone(),
                },
                "ext.root",
                agos_domain::JsonValue::Integer(1),
            )
            .expect("root state"),
            HookStateEntry::new(
                HookStateScope::Message {
                    message_id: msg.clone(),
                },
                "ext.message",
                agos_domain::JsonValue::Integer(1),
            )
            .expect("message state"),
        ] {
            let proposal = SpecialBlockProposal::new(
                MessageSource::System,
                Provenance::System,
                prompt_payload("fork", &thread_id),
            )
            .with_state_update(entry);
            let (accepted, updates) = filter_proposals(vec![proposal], &history, None, &[]);
            assert!(accepted.is_empty());
            assert!(updates.is_empty());
        }
    }

    #[test]
    fn inv_thr_10_lane_ignores_client_metadata_and_dedupes_only_structural_payload() {
        // INV-THR-10: the lane never reads client/user metadata as internal
        // control. Semantic duplicate suppression belongs to the extension.
        let thread_id = ThreadId::parse("thr_01800000-0000-7000-8000-000000000011").unwrap();
        let root = MessageId::parse("msg_01800000-0000-7000-8000-000000000010").unwrap();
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
        let state_entry = |value: u64| {
            HookStateEntry::new(
                HookStateScope::RootTurn {
                    trigger_message_id: root.clone(),
                },
                "ext.state",
                agos_domain::JsonValue::Unsigned(value),
            )
            .expect("state entry")
        };
        let proposal =
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, payload.clone())
                .with_state_update(state_entry(1));
        let delivered = [root.clone()];
        let (accepted, updates) =
            filter_proposals(vec![proposal.clone()], &history, Some(&root), &delivered);
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].value, agos_domain::JsonValue::Unsigned(1));
        assert_eq!(
            accepted[0].payload.as_ref(),
            Some(&expected_payload),
            "forged metadata cannot suppress the block"
        );
        // Same-batch identical block payload is structurally deduped; state
        // updates still merge (last entry wins).
        let duplicate =
            SpecialBlockProposal::new(MessageSource::System, Provenance::System, payload)
                .with_state_update(state_entry(2));
        let (accepted, updates) =
            filter_proposals(vec![proposal, duplicate], &history, Some(&root), &delivered);
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].value, agos_domain::JsonValue::Unsigned(2));
    }

    fn lane_test_message(
        id: &str,
        thread_id: &ThreadId,
        text: &str,
        special: Option<SpecialPayload>,
    ) -> Message {
        let content = match special {
            Some(payload) => vec![ContentBlock::Special(
                SpecialBlock::new(payload, Provenance::System).expect("special"),
            )],
            None => vec![ContentBlock::text(text, Provenance::User)],
        };
        Message::from_parts(
            MessageId::parse(id).unwrap(),
            thread_id.clone(),
            if content
                .iter()
                .any(|block| matches!(block, ContentBlock::Special(_)))
            {
                MessageSource::System
            } else {
                MessageSource::User
            },
            Some(ItemType::User),
            content,
            true,
            "",
            None,
            Timestamp::from_unix_millis(1),
        )
    }

    fn lane_test_history(
        thread_id: &ThreadId,
        messages: Vec<Message>,
        events: Vec<EventEnvelope>,
    ) -> LogicalHistory {
        LogicalHistory::from_head(Some(Arc::new(HistorySegment::new(
            SegmentId::parse("seg_01800000-0000-7000-8000-000000000099").unwrap(),
            thread_id.clone(),
            None,
            Arc::<[EventEnvelope]>::from(events),
            Arc::from(messages),
        ))))
    }

    fn root_proposal(thread_id: &ThreadId, target: &MessageId) -> SpecialBlockProposal {
        let entry = HookStateEntry::new(
            HookStateScope::RootTurn {
                trigger_message_id: target.clone(),
            },
            "ext.root",
            agos_domain::JsonValue::Integer(1),
        )
        .expect("root state");
        SpecialBlockProposal::new(
            MessageSource::System,
            Provenance::System,
            prompt_payload("root", thread_id),
        )
        .with_state_update(entry)
    }

    fn message_proposal(thread_id: &ThreadId, target: &MessageId) -> SpecialBlockProposal {
        let entry = HookStateEntry::new(
            HookStateScope::Message {
                message_id: target.clone(),
            },
            "ext.message",
            agos_domain::JsonValue::Integer(1),
        )
        .expect("message state");
        SpecialBlockProposal::new(
            MessageSource::System,
            Provenance::System,
            prompt_payload("message", thread_id),
        )
        .with_state_update(entry)
    }

    #[test]
    fn inv_thr_10_root_turn_scope_only_accepts_current_or_effective_trigger() {
        // INV-THR-10 / INV-PERS-12: RootTurn state targets only the current
        // or effective original root trigger; arbitrary historical ids and the
        // placeholder sentinel are rejected.
        let thread_id = ThreadId::parse("thr_01800000-0000-7000-8000-000000000021").unwrap();
        let orig = MessageId::parse("msg_01800000-0000-7000-8000-000000000021").unwrap();
        let other = MessageId::parse("msg_01800000-0000-7000-8000-000000000022").unwrap();
        let restart = MessageId::parse("msg_01800000-0000-7000-8000-000000000023").unwrap();
        let events = vec![EventEnvelope::for_thread(
            BotId::parse("bot_01800000-0000-7000-8000-000000000021").unwrap(),
            thread_id.clone(),
            Timestamp::from_unix_millis(2),
            EventPayload::TurnResumed(agos_domain::TurnResumedPayload {
                trigger_message_id: orig.clone(),
                attempt: 1,
            }),
        )];
        let history = lane_test_history(
            &thread_id,
            vec![
                lane_test_message(orig.as_str(), &thread_id, "original", None),
                lane_test_message(other.as_str(), &thread_id, "other", None),
                lane_test_message(
                    restart.as_str(),
                    &thread_id,
                    "",
                    Some(SpecialPayload::RestartNotice(
                        agos_domain::RestartNoticePayload {
                            attempt: 1,
                            message: agos_domain::special::RESTART_NOTICE_MESSAGE.to_owned(),
                        },
                    )),
                ),
            ],
            events,
        );
        assert_eq!(
            effective_root_trigger(&history, &restart, false),
            orig,
            "RestartNotice trigger resolves to effective original trigger"
        );
        let (accepted, updates) = filter_proposals(
            vec![root_proposal(&thread_id, &orig)],
            &history,
            Some(&orig),
            &[],
        );
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.len(), 1);
        // Effective original trigger is accepted when the caller passes it for
        // a RestartNotice root.
        let effective = effective_root_trigger(&history, &restart, false);
        let (accepted, updates) = filter_proposals(
            vec![root_proposal(&thread_id, &effective)],
            &history,
            Some(&effective),
            &[],
        );
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.len(), 1);
        // Arbitrary historical message id is not a root trigger.
        let (accepted, updates) = filter_proposals(
            vec![root_proposal(&thread_id, &other)],
            &history,
            Some(&orig),
            &[],
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
        // A synthetic restart trigger id is not the effective original trigger.
        let (accepted, updates) = filter_proposals(
            vec![root_proposal(&thread_id, &restart)],
            &history,
            Some(&orig),
            &[],
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
        // Placeholder is never a valid RootTurn target even if passed as root
        // or marked delivered.
        let placeholder = placeholder_id();
        let delivered = [placeholder.clone()];
        let (accepted, updates) = filter_proposals(
            vec![root_proposal(&thread_id, &placeholder)],
            &history,
            Some(&placeholder),
            &delivered,
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
    }

    #[test]
    fn inv_thr_10_message_scope_only_accepts_history_or_delivered_targets() {
        // INV-THR-10 / INV-PERS-12: Message-scope state targets only messages
        // in the frozen logical history or delivered in this batch; init
        // boundaries allow Thread scope only.
        let thread_id = ThreadId::parse("thr_01800000-0000-7000-8000-000000000031").unwrap();
        let root = MessageId::parse("msg_01800000-0000-7000-8000-000000000031").unwrap();
        let historical = MessageId::parse("msg_01800000-0000-7000-8000-000000000032").unwrap();
        let delivered = MessageId::parse("msg_01800000-0000-7000-8000-000000000033").unwrap();
        let missing = MessageId::parse("msg_01800000-0000-7000-8000-000000000034").unwrap();
        let history = lane_test_history(
            &thread_id,
            vec![
                lane_test_message(root.as_str(), &thread_id, "root", None),
                lane_test_message(historical.as_str(), &thread_id, "hist", None),
            ],
            Vec::new(),
        );
        let (accepted, updates) = filter_proposals(
            vec![message_proposal(&thread_id, &historical)],
            &history,
            Some(&root),
            &[],
        );
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.len(), 1);
        let (accepted, updates) = filter_proposals(
            vec![message_proposal(&thread_id, &delivered)],
            &history,
            Some(&root),
            std::slice::from_ref(&delivered),
        );
        assert_eq!(accepted.len(), 1);
        assert_eq!(updates.len(), 1);
        // Missing target is rejected even if it is a valid message id shape.
        let (accepted, updates) = filter_proposals(
            vec![message_proposal(&thread_id, &missing)],
            &history,
            Some(&root),
            &[],
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
        // Placeholder is rejected even if listed as delivered.
        let placeholder = placeholder_id();
        let (accepted, updates) = filter_proposals(
            vec![message_proposal(&thread_id, &placeholder)],
            &history,
            Some(&root),
            std::slice::from_ref(&placeholder),
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
        // ThreadInit/ForkInit (root_trigger None) reject Message scope.
        let (accepted, updates) = filter_proposals(
            vec![message_proposal(&thread_id, &historical)],
            &history,
            None,
            std::slice::from_ref(&historical),
        );
        assert!(accepted.is_empty());
        assert!(updates.is_empty());
    }
}
