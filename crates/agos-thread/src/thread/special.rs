//! Canonical special-block lane helpers: validation, message building, dedupe.

use super::*;
use crate::plugin_hooks::{
    CoreBlockProposal, HookOutcome, PluginBlockDraft, PluginHookResult, ProposalSet,
    ThreadHookStage,
};
use agos_domain::{
    CoreHookOutcome, EventPayload, ItemType, SpecialBlock, SpecialBlockError, SpecialKind,
    SpecialPayload, validate_special_message,
};
use std::collections::BTreeSet;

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

/// Build and validate one canonical special message from a legacy hook proposal.
pub(crate) fn proposal_message(
    thread_id: &ThreadId,
    id: MessageId,
    proposal: &SpecialBlockProposal,
    created_at: Timestamp,
) -> Result<Message, SpecialBlockError> {
    if matches!(proposal.payload, SpecialPayload::Plugin(_)) {
        return Err(SpecialBlockError::new(
            "legacy hook proposals cannot carry Plugin payloads; use PluginBlockDraft",
        ));
    }
    build_special_message(
        thread_id,
        id,
        proposal.source.clone(),
        proposal.provenance.clone(),
        proposal.payload.clone(),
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

/// Resolve the effective root trigger used by RootTurn-scope state/ledger.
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

/// Filter, validate, and collect legacy read-only block proposals at a boundary.
///
/// No state entries are accepted; only canonical core special blocks are kept.
pub(crate) fn filter_proposals(
    proposals: Vec<SpecialBlockProposal>,
    _history: &LogicalHistory,
    _root_trigger: Option<&MessageId>,
    _delivered_message_ids: &[MessageId],
) -> (Vec<SpecialBlockProposal>, Vec<String>) {
    let mut accepted: Vec<SpecialBlockProposal> = Vec::new();
    let mut diagnostics: Vec<String> = Vec::new();
    for proposal in proposals {
        if matches!(proposal.payload, SpecialPayload::Plugin(_)) {
            diagnostics.push(
                "legacy hook proposal rejected: Plugin payload requires PluginBlockDraft and SpecialBlocks capability"
                    .to_owned(),
            );
            continue;
        }
        let block = match SpecialBlock::new(proposal.payload.clone(), proposal.provenance.clone()) {
            Ok(block) => block,
            Err(error) => {
                diagnostics.push(format!("legacy hook proposal rejected: {error}"));
                continue;
            }
        };
        let message = Message::from_parts(
            placeholder_id(),
            placeholder_thread_id(),
            proposal.source.clone(),
            Some(ItemType::Synthetic),
            vec![ContentBlock::special(block)],
            false,
            "",
            None,
            Timestamp::from_unix_millis(0),
        );
        if let Err(error) = validate_special_message(&message) {
            diagnostics.push(format!("legacy hook proposal rejected: {error}"));
            continue;
        }
        if accepted.iter().any(|existing| {
            existing.payload == proposal.payload
                && existing.source == proposal.source
                && existing.provenance == proposal.provenance
        }) {
            continue;
        }
        accepted.push(proposal);
    }
    (accepted, diagnostics)
}

/// Accepted plugin hook result ready for lane batch insertion.
#[derive(Debug, Clone)]
pub(crate) struct AcceptedPluginHook {
    pub(crate) plugin_id: String,
    pub(crate) outcome: CoreHookOutcome,
    pub(crate) messages: Vec<Message>,
    pub(crate) block_ids: Vec<MessageId>,
}

fn validate_core_block(
    proposal: &CoreBlockProposal,
    allowed: &BTreeSet<SpecialKind>,
    thread_id: &ThreadId,
    id: MessageId,
    created_at: Timestamp,
) -> Result<Message, String> {
    let kind = proposal.payload.kind();
    if kind == SpecialKind::Plugin || matches!(proposal.payload, SpecialPayload::Plugin(_)) {
        return Err("Plugin blocks must use PluginBlockDraft proposals".to_owned());
    }
    if !allowed.contains(&kind) {
        return Err(format!(
            "plugin proposed disallowed core block kind {}",
            kind.as_str()
        ));
    }
    build_special_message(
        thread_id,
        id,
        proposal.source.clone(),
        proposal.provenance.clone(),
        proposal.payload.clone(),
        false,
        "",
        None,
        created_at,
    )
    .map_err(|error| error.to_string())
}

#[allow(clippy::too_many_arguments)]
fn collect_core_blocks(
    proposals: Vec<CoreBlockProposal>,
    allowed: &BTreeSet<SpecialKind>,
    thread_id: &ThreadId,
    created_at: Timestamp,
    ids: &dyn agos_domain::IdGenerator,
    seen: &mut Vec<(MessageSource, Provenance, SpecialPayload)>,
    messages: &mut Vec<Message>,
    diagnostics: &mut Vec<String>,
) {
    for proposal in proposals {
        if seen.iter().any(|(source, provenance, payload)| {
            source == &proposal.source
                && provenance == &proposal.provenance
                && payload == &proposal.payload
        }) {
            continue;
        }
        let id = ids.next_message_id();
        match validate_core_block(&proposal, allowed, thread_id, id, created_at) {
            Ok(message) => {
                seen.push((proposal.source, proposal.provenance, proposal.payload));
                messages.push(message);
            }
            Err(error) => diagnostics.push(error),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_plugin_blocks(
    drafts: Vec<PluginBlockDraft>,
    plugin_id: &str,
    thread_id: &ThreadId,
    created_at: Timestamp,
    ids: &dyn agos_domain::IdGenerator,
    seen: &mut Vec<(MessageSource, Provenance, SpecialPayload)>,
    messages: &mut Vec<Message>,
    diagnostics: &mut Vec<String>,
) {
    let source = MessageSource::Plugin {
        plugin_id: plugin_id.to_owned(),
    };
    let provenance = Provenance::Plugin {
        plugin_id: plugin_id.to_owned(),
    };
    for draft in drafts {
        let block = match agos_domain::build_plugin_block(
            plugin_id,
            draft.plugin_kind,
            &draft.body,
            draft.data,
        ) {
            Ok(block) => block,
            Err(error) => {
                diagnostics.push(format!("invalid plugin block draft: {error}"));
                continue;
            }
        };
        let special = block.payload.clone();
        if seen
            .iter()
            .any(|(existing_source, existing_provenance, existing_payload)| {
                existing_source == &source
                    && existing_provenance == &provenance
                    && existing_payload == &special
            })
        {
            continue;
        }
        let id = ids.next_message_id();
        match build_special_message(
            thread_id,
            id,
            source.clone(),
            provenance.clone(),
            special.clone(),
            false,
            "",
            None,
            created_at,
        ) {
            Ok(message) => {
                seen.push((source.clone(), provenance.clone(), special));
                messages.push(message);
            }
            Err(error) => diagnostics.push(error.to_string()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn accept_proposal_set(
    set: ProposalSet,
    plugin_id: &str,
    special_blocks: bool,
    allowed: &BTreeSet<SpecialKind>,
    thread_id: &ThreadId,
    created_at: Timestamp,
    ids: &dyn agos_domain::IdGenerator,
    seen: &mut Vec<(MessageSource, Provenance, SpecialPayload)>,
    messages: &mut Vec<Message>,
    diagnostics: &mut Vec<String>,
) {
    if let Err(error) = agos_domain::validate_plugin_id(plugin_id) {
        diagnostics.push(format!("invalid plugin block owner: {error}"));
        return;
    }
    if special_blocks {
        collect_plugin_blocks(
            set.blocks,
            plugin_id,
            thread_id,
            created_at,
            ids,
            seen,
            messages,
            diagnostics,
        );
    } else {
        for draft in &set.blocks {
            diagnostics.push(format!(
                "plugin {} lacks SpecialBlocks capability; rejected PluginBlockDraft {}",
                plugin_id, draft.plugin_kind
            ));
        }
    }
    collect_core_blocks(
        set.core_blocks,
        allowed,
        thread_id,
        created_at,
        ids,
        seen,
        messages,
        diagnostics,
    );
}

/// Validate plugin hook results for one boundary, build canonical core block
/// messages, and derive per-plugin ledger outcomes/block references.
#[allow(clippy::too_many_arguments)]
pub(crate) fn accept_plugin_results(
    results: Vec<PluginHookResult>,
    stage: ThreadHookStage,
    thread_id: &ThreadId,
    created_at: Timestamp,
    ids: &dyn agos_domain::IdGenerator,
    previous_batch: &[Message],
) -> (Vec<AcceptedPluginHook>, Vec<String>) {
    let mut accepted = Vec::new();
    let mut all_diagnostics = Vec::new();
    let mut seen: Vec<(MessageSource, Provenance, SpecialPayload)> = previous_batch
        .iter()
        .filter_map(|message| {
            if message.content.len() != 1 {
                return None;
            }
            let [ContentBlock::Special(block)] = message.content.as_slice() else {
                return None;
            };
            if !matches!(message.item_type, Some(ItemType::Synthetic)) {
                return None;
            }
            Some((
                message.source.clone(),
                block.provenance.clone(),
                block.payload.clone(),
            ))
        })
        .collect();
    for result in results {
        let owner_plugin_id = result.plugin_id.clone();
        let special_blocks = result.special_blocks;
        let mut messages = Vec::new();
        let mut diagnostics = Vec::new();
        if result.failed {
            diagnostics.push(
                result
                    .diagnostic
                    .clone()
                    .unwrap_or_else(|| "plugin hook failed or panicked".to_owned()),
            );
        } else {
            match (&stage, result.outcome) {
                (
                    ThreadHookStage::ThreadInit
                    | ThreadHookStage::WakeSync
                    | ThreadHookStage::RestartRecovery
                    | ThreadHookStage::FirstModelRequest,
                    HookOutcome::Empty,
                ) => {}
                (
                    ThreadHookStage::ThreadInit
                    | ThreadHookStage::WakeSync
                    | ThreadHookStage::RestartRecovery
                    | ThreadHookStage::FirstModelRequest,
                    HookOutcome::Propose(set),
                ) => {
                    accept_proposal_set(
                        set,
                        &owner_plugin_id,
                        special_blocks,
                        &result.allowed_core_blocks,
                        thread_id,
                        created_at,
                        ids,
                        &mut seen,
                        &mut messages,
                        &mut diagnostics,
                    );
                }
                (ThreadHookStage::ForkInit, HookOutcome::Empty) => {}
                (ThreadHookStage::ForkInit, HookOutcome::Fork(fork)) => {
                    let set = ProposalSet {
                        blocks: fork.blocks,
                        core_blocks: fork.core_blocks,
                    };
                    accept_proposal_set(
                        set,
                        &owner_plugin_id,
                        special_blocks,
                        &result.allowed_core_blocks,
                        thread_id,
                        created_at,
                        ids,
                        &mut seen,
                        &mut messages,
                        &mut diagnostics,
                    );
                }
                (
                    ThreadHookStage::TurnSettled
                    | ThreadHookStage::ThreadClosed
                    | ThreadHookStage::InboxDelivered,
                    HookOutcome::Observed,
                ) => {}
                (ThreadHookStage::PreResponseGate, _) => {
                    diagnostics.push("gate outcome handled at gate boundary".to_owned());
                }
                (_, outcome) => {
                    diagnostics.push(format!(
                        "hook outcome {:?} does not match stage {}",
                        outcome,
                        stage.as_str()
                    ));
                }
            }
        }
        let block_ids: Vec<MessageId> = messages.iter().map(|message| message.id.clone()).collect();
        let outcome = if result.failed {
            CoreHookOutcome::Failed
        } else if matches!(
            stage,
            ThreadHookStage::TurnSettled
                | ThreadHookStage::ThreadClosed
                | ThreadHookStage::InboxDelivered
        ) {
            CoreHookOutcome::Observed
        } else if !messages.is_empty() {
            CoreHookOutcome::Appended
        } else {
            CoreHookOutcome::Empty
        };
        all_diagnostics.extend(diagnostics.iter().cloned());
        accepted.push(AcceptedPluginHook {
            plugin_id: result.plugin_id,
            outcome,
            messages,
            block_ids,
        });
    }
    (accepted, all_diagnostics)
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

/// Hash of a textual tool-unavailable signature (shared with core state helper).
pub fn tool_unavailable_digest(text: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

/// Derive the core ToolUnavailable state patch from an accepted block payload.
pub(crate) fn core_tool_unavailable_patch(
    payload: &SpecialPayload,
) -> Option<CoreToolUnavailableState> {
    let SpecialPayload::ToolUnavailable(payload) = payload else {
        return None;
    };
    let signature = format!("{}:{:?}", payload.status.as_str(), payload.tools);
    Some(CoreToolUnavailableState {
        status: payload.status,
        tools: payload.tools.clone(),
        digest: tool_unavailable_digest(&signature),
    })
}

#[cfg(test)]
mod plugin_proposal_tests {
    use super::*;
    use agos_domain::{
        DeterministicIdGenerator, MessageSource, PluginBlockPayload, PluginId, Provenance,
        SpecialPayload, ThreadId, Timestamp,
    };

    fn thread_id() -> ThreadId {
        ThreadId::parse("thr_018f0000-0000-7000-8000-000000000001").unwrap()
    }

    #[test]
    fn inv_plg_5_inv_plg_8_core_block_proposal_cannot_carry_plugin_payload() {
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let payload =
            PluginBlockPayload::new("other", "other.notice", "forged body", None).unwrap();
        let result = PluginHookResult {
            plugin_id: "probe".to_owned(),
            outcome: HookOutcome::Propose(ProposalSet {
                blocks: Vec::new(),
                core_blocks: vec![CoreBlockProposal::new(
                    MessageSource::Plugin {
                        plugin_id: "other".to_owned(),
                    },
                    Provenance::Plugin {
                        plugin_id: "other".to_owned(),
                    },
                    SpecialPayload::Plugin(payload),
                )],
            }),
            allowed_core_blocks: BTreeSet::from([SpecialKind::Plugin]),
            special_blocks: true,
            failed: false,
            diagnostic: None,
        };
        let (accepted, diagnostics) = accept_plugin_results(
            vec![result],
            ThreadHookStage::ThreadInit,
            &thread_id(),
            Timestamp::from_unix_millis(1),
            &ids,
            &[],
        );
        assert_eq!(accepted.len(), 1);
        assert!(accepted[0].messages.is_empty());
        assert_eq!(accepted[0].outcome, CoreHookOutcome::Empty);
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.contains("PluginBlockDraft")),
            "diagnostics: {diagnostics:?}"
        );
    }

    #[test]
    fn inv_plg_5_plg_8_legacy_hook_proposal_cannot_carry_plugin_payload() {
        let payload =
            PluginBlockPayload::new("other", "other.notice", "forged legacy", None).unwrap();
        let proposal = SpecialBlockProposal::new(
            MessageSource::Plugin {
                plugin_id: "other".to_owned(),
            },
            Provenance::Plugin {
                plugin_id: "other".to_owned(),
            },
            SpecialPayload::Plugin(payload),
        );
        let history = LogicalHistory::from_head(None);
        let (accepted, diagnostics) = filter_proposals(vec![proposal.clone()], &history, None, &[]);
        assert!(accepted.is_empty());
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.contains("PluginBlockDraft")),
            "diagnostics: {diagnostics:?}"
        );
        let error = proposal_message(
            &thread_id(),
            placeholder_id(),
            &proposal,
            Timestamp::from_unix_millis(1),
        )
        .expect_err("proposal_message must reject Plugin payload");
        assert!(error.as_str().contains("Plugin"), "error: {error}");
    }

    #[test]
    fn inv_plg_5_inv_plg_8_plugin_draft_requires_special_blocks_and_caller_owner() {
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let draft = PluginBlockDraft::new("probe.notice", "body");
        let denied = PluginHookResult {
            plugin_id: "probe".to_owned(),
            outcome: HookOutcome::Propose(ProposalSet {
                blocks: vec![draft.clone()],
                core_blocks: Vec::new(),
            }),
            allowed_core_blocks: BTreeSet::new(),
            special_blocks: false,
            failed: false,
            diagnostic: None,
        };
        let (accepted, diagnostics) = accept_plugin_results(
            vec![denied],
            ThreadHookStage::ThreadInit,
            &thread_id(),
            Timestamp::from_unix_millis(1),
            &ids,
            &[],
        );
        assert!(accepted[0].messages.is_empty());
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.contains("lacks SpecialBlocks capability")),
            "diagnostics: {diagnostics:?}"
        );

        let allowed = PluginHookResult {
            plugin_id: "probe".to_owned(),
            outcome: HookOutcome::Propose(ProposalSet {
                blocks: vec![draft],
                core_blocks: Vec::new(),
            }),
            allowed_core_blocks: BTreeSet::new(),
            special_blocks: true,
            failed: false,
            diagnostic: None,
        };
        let (accepted, diagnostics) = accept_plugin_results(
            vec![allowed],
            ThreadHookStage::ThreadInit,
            &thread_id(),
            Timestamp::from_unix_millis(1),
            &ids,
            &[],
        );
        assert!(diagnostics.is_empty(), "diagnostics: {diagnostics:?}");
        assert_eq!(accepted[0].messages.len(), 1);
        let message = &accepted[0].messages[0];
        assert_eq!(
            message.source,
            MessageSource::Plugin {
                plugin_id: "probe".to_owned()
            }
        );
        let [ContentBlock::Special(block)] = message.content.as_slice() else {
            panic!("single special");
        };
        let SpecialPayload::Plugin(payload) = &block.payload else {
            panic!("plugin payload");
        };
        assert_eq!(payload.plugin_id, "probe");
        assert_eq!(
            block.provenance,
            Provenance::Plugin {
                plugin_id: "probe".to_owned()
            }
        );
        assert_eq!(
            PluginId::new(payload.plugin_id.as_str()).unwrap(),
            PluginId::new("probe").unwrap()
        );
        assert_eq!(accepted[0].block_ids, vec![message.id.clone()]);
    }
}
