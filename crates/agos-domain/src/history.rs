//! Immutable shared history segments, logical views, and pure history filtering.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use crate::events::{EventEnvelope, EventPayload, SegmentMeta};
use crate::id::{BotId, MessageId, SegmentId, ThreadId, ToolCallId, TurnId};
use crate::message::{ContentBlock, Message};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Immutable shared history segment.
///
/// Once constructed, event and message arrays are shared through `Arc` and
/// never mutated. A child segment extends an existing head in O(new) without
/// copying prefix events, messages, or remapping identifiers.
#[derive(Debug, Clone)]
pub struct HistorySegment {
    /// Opaque `seg_` identifier.
    pub id: SegmentId,
    /// Thread that produced this segment.
    pub owner_thread_id: ThreadId,
    /// Parent segment in the shared chain, if any.
    pub parent: Option<Arc<HistorySegment>>,
    /// Shared immutable events in this segment only.
    pub events: Arc<[EventEnvelope]>,
    /// Shared immutable messages in this segment only.
    pub messages: Arc<[Message]>,
}

impl HistorySegment {
    /// Construct a segment from new events and messages only.
    pub fn new(
        id: SegmentId,
        owner_thread_id: ThreadId,
        parent: Option<Arc<HistorySegment>>,
        events: impl Into<Arc<[EventEnvelope]>>,
        messages: impl Into<Arc<[Message]>>,
    ) -> Self {
        Self {
            id,
            owner_thread_id,
            parent,
            events: events.into(),
            messages: messages.into(),
        }
    }

    /// Create an immutable child segment over `parent` in O(new), sharing the
    /// parent `Arc` without copying prefix data or remapping identifiers.
    pub fn append_child(
        parent: &Arc<HistorySegment>,
        id: SegmentId,
        owner_thread_id: ThreadId,
        events: impl Into<Arc<[EventEnvelope]>>,
        messages: impl Into<Arc<[Message]>>,
    ) -> Arc<Self> {
        Arc::new(Self::new(
            id,
            owner_thread_id,
            Some(Arc::clone(parent)),
            events,
            messages,
        ))
    }
}

/// Logical old-to-new view over an immutable segment parent chain.
///
/// Construction collects only the segment references along the parent chain;
/// it never flattens or clones messages or events.
#[derive(Debug, Clone, Default)]
pub struct LogicalHistory {
    segments: Vec<Arc<HistorySegment>>,
}

impl LogicalHistory {
    /// Build a logical view from the current head segment.
    pub fn from_head(head: Option<Arc<HistorySegment>>) -> Self {
        let mut segments = Vec::new();
        let mut current = head;
        while let Some(segment) = current {
            current = segment.parent.clone();
            segments.push(segment);
        }
        segments.reverse();
        Self { segments }
    }

    /// Build a logical view from a non-empty head segment.
    pub fn from_segment(head: Arc<HistorySegment>) -> Self {
        Self::from_head(Some(head))
    }

    /// Return segments in old-to-new order.
    pub fn segments(&self) -> &[Arc<HistorySegment>] {
        &self.segments
    }

    /// Whether the logical view contains no segments.
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// Iterate events in old-to-new segment and within-segment order.
    pub fn iter_events(&self) -> impl Iterator<Item = &EventEnvelope> {
        self.segments
            .iter()
            .flat_map(|segment| segment.events.iter())
    }

    /// Iterate messages in old-to-new segment and within-segment order.
    pub fn iter_messages(&self) -> impl Iterator<Item = &Message> {
        self.segments
            .iter()
            .flat_map(|segment| segment.messages.iter())
    }
}

/// Pure query over a logical history view.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryQuery {
    /// Skip messages through this identifier (inclusive) in logical order.
    #[serde(default)]
    pub after_message_id: Option<MessageId>,
    /// Restrict the page to this exact message identifier.
    #[serde(default)]
    pub message_id: Option<MessageId>,
    /// Restrict to messages associated with this turn identifier.
    #[serde(default)]
    pub turn_id: Option<TurnId>,
    /// Character offset applied to the page text window.
    #[serde(default)]
    pub char_offset: usize,
    /// Maximum characters returned in the page text window.
    #[serde(default)]
    pub max_chars: Option<usize>,
    /// Maximum messages returned in the page.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Number of messages before the anchor included in an around-anchor window.
    #[serde(default)]
    pub before: Option<usize>,
    /// Number of messages after the anchor included in an around-anchor window.
    #[serde(default)]
    pub after: Option<usize>,
    /// Return the messages strictly before this identifier (backward paging anchor).
    #[serde(default)]
    pub before_message_id: Option<MessageId>,
}

/// Result page of [`filter_history`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryPage {
    /// Selected messages in logical order.
    pub messages: Vec<Message>,
    /// Whether additional messages remain after this page (`has_more_after` alias).
    pub has_more: bool,
    /// Whether additional messages exist before this page.
    #[serde(default)]
    pub has_more_before: bool,
    /// Whether additional messages exist after this page.
    #[serde(default)]
    pub has_more_after: bool,
    /// Last returned message identifier when more messages remain after this page.
    pub next_after_message_id: Option<MessageId>,
    /// First returned message identifier when more messages exist before this page.
    #[serde(default)]
    pub prev_before_message_id: Option<MessageId>,
    /// Effective character offset used for `text`.
    pub char_offset: usize,
    /// Total character count of the selected messages' text fragments.
    pub total_chars: usize,
    /// Next character offset when more characters remain.
    pub next_char_offset: Option<usize>,
    /// Character window of the selected messages' text fragments.
    pub text: String,
}

/// History snapshot returned through the host history port.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistorySnapshot {
    /// Queried Thread identifier.
    pub thread_id: ThreadId,
    /// Filtered page.
    pub page: HistoryPage,
}

/// Storage DTO for one shared immutable segment.
#[derive(Debug, Clone, PartialEq)]
pub struct HistorySegmentDto {
    /// Opaque segment identifier.
    pub segment_id: SegmentId,
    /// Thread that produced the segment.
    pub owner_thread_id: ThreadId,
    /// Parent segment identifier, if any.
    pub parent_segment_id: Option<SegmentId>,
    /// Events stored in this segment.
    pub events: Vec<EventEnvelope>,
    /// Messages stored in this segment.
    pub messages: Vec<Message>,
}

impl HistorySegmentDto {
    /// Borrow this DTO's segment boundary metadata.
    pub fn meta(&self) -> SegmentMeta {
        SegmentMeta {
            segment_id: self.segment_id.clone(),
            parent_segment_id: self.parent_segment_id.clone(),
        }
    }
}

/// Storage DTO for a fork record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkRestore {
    /// Source Thread that was captured.
    pub source_thread_id: ThreadId,
    /// Source head segment captured at the fork point, if any.
    pub prefix_head_segment_id: Option<SegmentId>,
    /// Init segment produced by the fork.
    pub init_segment_id: SegmentId,
}

/// Storage DTO needed to restore one Thread from its own segments and head reference.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadRestoreInput {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Current head segment identifier, if any.
    pub head_segment_id: Option<SegmentId>,
    /// Fork metadata, if this Thread was created by a fork.
    pub fork: Option<ForkRestore>,
    /// Core-owned hook execution ledger records restored from storage.
    pub core_ledger: Vec<crate::core_ledger::CoreHookExecution>,
    /// Core-owned structured thread state restored from storage.
    pub core_state: crate::core_ledger::CoreThreadState,
}

fn normalize_text_char_offset(offset: usize, total: usize) -> usize {
    offset.min(total)
}

fn render_page_text(messages: &[Message]) -> String {
    let mut fragments = Vec::new();
    for message in messages {
        for block in &message.content {
            if let ContentBlock::Text { text, .. } = block {
                fragments.push(text.as_str());
            }
        }
    }
    fragments.join("\n")
}

fn take_char_window(
    text: &str,
    offset: usize,
    max_chars: Option<usize>,
) -> (String, usize, Option<usize>) {
    let chars: Vec<char> = text.chars().collect();
    let total = chars.len();
    let start = normalize_text_char_offset(offset, total);
    let end = match max_chars {
        Some(limit) => start.saturating_add(limit).min(total),
        None => total,
    };
    let window: String = chars[start..end].iter().collect();
    let next_offset = if end < total { Some(end) } else { None };
    (window, start, next_offset)
}

fn turn_scoped_message_ids(history: &LogicalHistory, turn_id: &TurnId) -> BTreeSet<MessageId> {
    let mut message_ids = BTreeSet::new();
    let mut call_ids: BTreeSet<ToolCallId> = BTreeSet::new();
    for event in history.iter_events() {
        match &event.payload {
            EventPayload::ModelRequested(payload) if &payload.turn_id == turn_id => {
                message_ids.insert(payload.trigger_message_id.clone());
                message_ids.insert(payload.reply_message_id.clone());
            }
            EventPayload::ModelResponded(payload) if &payload.turn_id == turn_id => {
                message_ids.insert(payload.reply_message_id.clone());
            }
            EventPayload::ModelFailed(payload) if &payload.turn_id == turn_id => {
                message_ids.insert(payload.trigger_message_id.clone());
                message_ids.insert(payload.reply_message_id.clone());
            }
            EventPayload::StepCheckpointed(payload) if &payload.turn_id == turn_id => {
                message_ids.insert(payload.reply_message_id.clone());
                message_ids.extend(payload.consumed_message_ids.iter().cloned());
            }
            EventPayload::ToolCallStarted(payload) if &payload.turn_id == turn_id => {
                message_ids.insert(payload.reply_message_id.clone());
                call_ids.insert(payload.call_id.clone());
            }
            EventPayload::JobStarted(payload) if &payload.turn_id == turn_id => {
                message_ids.insert(payload.reply_message_id.clone());
                call_ids.insert(payload.call_id.clone());
            }
            _ => {}
        }
    }
    for message in history.iter_messages() {
        let references_call = message.content.iter().any(|block| match block {
            ContentBlock::ToolCall { call_id, .. } | ContentBlock::ToolResult { call_id, .. } => {
                call_ids.contains(call_id)
            }
            ContentBlock::Text { .. } | ContentBlock::Special(_) => false,
        });
        if references_call {
            message_ids.insert(message.id.clone());
        }
    }
    message_ids
}

/// The single pure filtering/pagination/character-window function over logical history.
///
/// Bot and permission checks belong to the caller. With `before`/`after` both
/// `None` the legacy behavior is preserved: `turn_id` restricts messages to
/// those associated with turn-scoped events (model.requested/responded/failed,
/// step.checkpointed, tool.call.started, job.started), `message_id` restricts to
/// one message, `after_message_id` skips through that message in logical order,
/// and `limit` takes the first page messages. When either `before` or `after` is
/// `Some`, `filter_history` runs an around-anchor window: `message_id` or
/// `turn_id` selects the anchor span, a missing anchor selects the latest
/// message, `before`/`after` extend the window by messages on each side, and
/// `limit` caps the returned window from its start. `before_message_id` pages
/// backward with at most `limit` messages strictly before the paging anchor.
/// `has_more_before`/`has_more_after` describe both directions; the paging
/// boundary message ids hold the edges for the next call.
/// `char_offset`/`max_chars` window the newline-joined text fragments of the
/// selected messages without truncating the message entries themselves.
pub fn filter_history(history: &LogicalHistory, query: &HistoryQuery) -> HistoryPage {
    let all: Vec<&Message> = history.iter_messages().collect();
    let turn_ids = query
        .turn_id
        .as_ref()
        .map(|turn_id| turn_scoped_message_ids(history, turn_id));
    let windowed = query.before.is_some() || query.after.is_some();

    let mut messages: Vec<Message> = Vec::new();
    let mut has_more = false;
    let mut has_more_before = false;
    let mut has_more_after = false;
    let mut next_after_message_id = None;
    let mut prev_before_message_id = None;

    if let Some(before_message_id) = &query.before_message_id {
        if let Some(anchor_index) = all
            .iter()
            .position(|message| &message.id == before_message_id)
        {
            let limit = query.limit.unwrap_or(usize::MAX);
            let start = anchor_index.saturating_sub(limit);
            messages = all[start..anchor_index]
                .iter()
                .map(|message| (*message).clone())
                .collect();
            has_more_before = start > 0;
            has_more_after = anchor_index < all.len();
            has_more = has_more_after;
            if has_more_before {
                prev_before_message_id = messages.first().map(|message| message.id.clone());
            }
            if has_more_after {
                next_after_message_id = messages.last().map(|message| message.id.clone());
            }
        }
    } else if windowed {
        let before = query.before.unwrap_or(0);
        let after = query.after.unwrap_or(0);
        let anchor_range = if let Some(message_id) = &query.message_id {
            all.iter()
                .position(|message| &message.id == message_id)
                .map(|index| (index, index))
        } else if query.turn_id.is_some() {
            let mut indices = all.iter().enumerate().filter_map(|(index, message)| {
                turn_ids
                    .as_ref()
                    .is_some_and(|ids| ids.contains(&message.id))
                    .then_some(index)
            });
            let first = indices.next();
            first.map(|first| {
                let mut last = first;
                for index in indices {
                    last = index;
                }
                (first, last)
            })
        } else if let Some(after_message_id) = &query.after_message_id {
            all.iter()
                .position(|message| &message.id == after_message_id)
                .map(|index| (index, index))
        } else if all.is_empty() {
            None
        } else {
            let last = all.len() - 1;
            Some((last, last))
        };

        if let Some((anchor_start, anchor_end)) = anchor_range {
            let start = anchor_start.saturating_sub(before);
            let end = anchor_end
                .saturating_add(1)
                .saturating_add(after)
                .min(all.len());
            let mut range = &all[start..end];
            if let Some(limit) = query.limit
                && range.len() > limit
            {
                range = &range[..limit];
            }
            if !range.is_empty() {
                let last_index = start + range.len() - 1;
                messages = range.iter().map(|message| (*message).clone()).collect();
                has_more_before = start > 0;
                has_more_after = last_index + 1 < all.len();
                has_more = has_more_after;
                if has_more_before {
                    prev_before_message_id = messages.first().map(|message| message.id.clone());
                }
                if has_more_after {
                    next_after_message_id = messages.last().map(|message| message.id.clone());
                }
            }
        }
    } else {
        let mut selected: Vec<&Message> = all
            .iter()
            .copied()
            .filter(|message| {
                turn_ids
                    .as_ref()
                    .is_none_or(|ids| ids.contains(&message.id))
            })
            .collect();
        if let Some(message_id) = &query.message_id {
            selected.retain(|message| &message.id == message_id);
        }
        let mut removed_before = 0usize;
        if let Some(after_message_id) = &query.after_message_id {
            match selected
                .iter()
                .position(|message| &message.id == after_message_id)
            {
                Some(index) => {
                    selected.drain(..=index);
                    removed_before = index + 1;
                }
                None => selected.clear(),
            }
        }

        let limit = query.limit.unwrap_or(usize::MAX);
        has_more_after = selected.len() > limit;
        has_more_before = removed_before > 0;
        has_more = has_more_after;
        let page_refs: Vec<&Message> = selected.into_iter().take(limit).collect();
        if has_more_before {
            prev_before_message_id = page_refs.first().map(|message| message.id.clone());
        }
        if has_more_after {
            next_after_message_id = page_refs.last().map(|message| message.id.clone());
        }
        messages = page_refs.into_iter().cloned().collect();
    }

    let full_text = render_page_text(&messages);
    let total_chars = full_text.chars().count();
    let (text, char_offset, next_char_offset) =
        take_char_window(&full_text, query.char_offset, query.max_chars);

    HistoryPage {
        messages,
        has_more,
        has_more_before,
        has_more_after,
        next_after_message_id,
        prev_before_message_id,
        char_offset,
        total_chars,
        next_char_offset,
        text,
    }
}
