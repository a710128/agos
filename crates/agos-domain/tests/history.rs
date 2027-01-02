//! Shared immutable history segment and pure filter tests.

use agos_domain::*;
use std::sync::Arc;

fn generator() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn text_message(g: &DeterministicIdGenerator, thread_id: &ThreadId, text: &str) -> Message {
    Message::new(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::User,
        vec![ContentBlock::text(text, Provenance::User)],
        true,
        text,
        Timestamp::from_unix_millis(7),
    )
}

fn appended_event(
    g: &DeterministicIdGenerator,
    thread_id: &ThreadId,
    message: &Message,
) -> EventEnvelope {
    EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id.clone(),
        Timestamp::from_unix_millis(7),
        EventPayload::MessageAppended(message.clone()),
    )
}

#[test]
fn inv_hist_1_3_5_segments_are_immutable_append_only_and_share_arcs() {
    // INV-HIST-1: HistorySegment is immutable after creation.
    // INV-HIST-3: shared segments are append-only; existing data remains readable.
    // INV-HIST-5: child creation is O(new), shares Parent Arc, copies no prefix data, and remaps no IDs.
    let g = generator();
    let thread_id = g.next_thread_id();
    let owner_id = thread_id.clone();
    let m1 = text_message(&g, &thread_id, "root");
    let e1 = appended_event(&g, &thread_id, &m1);
    let root = Arc::new(HistorySegment::new(
        g.next_segment_id(),
        owner_id.clone(),
        None,
        vec![e1.clone()],
        vec![m1.clone()],
    ));
    let root_events_ptr = Arc::as_ptr(&root.events);
    let root_messages_ptr = Arc::as_ptr(&root.messages);
    let root_id = root.id.clone();

    let fork_thread = g.next_thread_id();
    let m2 = text_message(&g, &fork_thread, "child");
    let e2 = appended_event(&g, &fork_thread, &m2);
    let child = HistorySegment::append_child(
        &root,
        g.next_segment_id(),
        fork_thread.clone(),
        vec![e2.clone()],
        vec![m2.clone()],
    );
    assert_eq!(child.parent.as_ref().expect("parent").id, root_id);
    assert!(Arc::ptr_eq(child.parent.as_ref().expect("parent"), &root));
    assert!(Arc::ptr_eq(
        &child.parent.as_ref().expect("parent").events,
        &root.events
    ));
    assert!(Arc::ptr_eq(
        &child.parent.as_ref().expect("parent").messages,
        &root.messages
    ));
    assert!(!Arc::ptr_eq(&child.events, &root.events));
    assert!(!Arc::ptr_eq(&child.messages, &root.messages));
    assert_eq!(Arc::as_ptr(&root.events), root_events_ptr);
    assert_eq!(Arc::as_ptr(&root.messages), root_messages_ptr);
    assert_eq!(child.events.len(), 1);
    assert_eq!(child.messages.len(), 1);
    assert_eq!(child.events[0], e2);
    assert_eq!(child.messages[0].id, m2.id);
    assert_eq!(root.events[0], e1);
    assert_eq!(root.messages[0].id, m1.id);
    assert_eq!(root.owner_thread_id, owner_id);
}

#[test]
fn inv_hist_2_5_parent_chain_and_fork_of_fork_do_not_expand() {
    // INV-HIST-2: each segment has a single parent; the shared chain is linear and acyclic.
    // INV-HIST-5: fork-of-fork captures the head without expanding the chain or remapping IDs.
    let g = generator();
    let root_thread = g.next_thread_id();
    let m_root = text_message(&g, &root_thread, "root");
    let e_root = appended_event(&g, &root_thread, &m_root);
    let root = Arc::new(HistorySegment::new(
        g.next_segment_id(),
        root_thread.clone(),
        None,
        vec![e_root.clone()],
        vec![m_root.clone()],
    ));

    let fork1_thread = g.next_thread_id();
    let m_fork1 = text_message(&g, &fork1_thread, "fork1");
    let fork1 = HistorySegment::append_child(
        &root,
        g.next_segment_id(),
        fork1_thread.clone(),
        vec![appended_event(&g, &fork1_thread, &m_fork1)],
        vec![m_fork1.clone()],
    );
    let fork2_thread = g.next_thread_id();
    let m_fork2 = text_message(&g, &fork2_thread, "fork2");
    let fork2 = HistorySegment::append_child(
        &fork1,
        g.next_segment_id(),
        fork2_thread.clone(),
        vec![appended_event(&g, &fork2_thread, &m_fork2)],
        vec![m_fork2.clone()],
    );

    assert!(Arc::ptr_eq(fork2.parent.as_ref().expect("parent"), &fork1));
    assert!(Arc::ptr_eq(
        fork2
            .parent
            .as_ref()
            .expect("parent")
            .parent
            .as_ref()
            .expect("grandparent"),
        &root
    ));
    assert!(fork2.parent.as_ref().expect("parent").parent.is_some());
    assert_eq!(fork2.messages.len(), 1);
    assert_eq!(fork2.messages[0].id, m_fork2.id);

    let history = LogicalHistory::from_head(Some(Arc::clone(&fork2)));
    let ids: Vec<SegmentId> = history
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect();
    assert_eq!(
        ids,
        vec![root.id.clone(), fork1.id.clone(), fork2.id.clone()]
    );
    let message_ids: Vec<MessageId> = history.iter_messages().map(|m| m.id.clone()).collect();
    assert_eq!(
        message_ids,
        vec![m_root.id.clone(), m_fork1.id.clone(), m_fork2.id.clone()]
    );
    let events: Vec<&EventEnvelope> = history.iter_events().collect();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].bot_id, e_root.bot_id);
    assert_eq!(root.messages[0].id, m_root.id);
    assert_eq!(history.iter_messages().count(), 3);
}

#[test]
fn filter_history_enforces_order_pagination_and_char_window() {
    let g = generator();
    let thread_id = g.next_thread_id();
    let texts = ["m0", "m1", "m2", "m3", "m4"];
    let messages: Vec<Message> = texts
        .iter()
        .map(|text| text_message(&g, &thread_id, text))
        .collect();
    let events = vec![EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id.clone(),
        Timestamp::from_unix_millis(7),
        EventPayload::MessageAppended(messages[0].clone()),
    )];
    let head = Arc::new(HistorySegment::new(
        g.next_segment_id(),
        thread_id.clone(),
        None,
        events,
        messages.clone(),
    ));
    let history = LogicalHistory::from_segment(head);
    let expected_ids: Vec<MessageId> = messages.iter().map(|m| m.id.clone()).collect();

    let full = filter_history(&history, &HistoryQuery::default());
    assert_eq!(
        full.messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        expected_ids
    );
    assert!(!full.has_more);
    assert!(full.next_after_message_id.is_none());
    assert_eq!(full.text, "m0\nm1\nm2\nm3\nm4");
    assert_eq!(full.total_chars, 14);
    assert_eq!(full.char_offset, 0);
    assert!(full.next_char_offset.is_none());

    let first = filter_history(
        &history,
        &HistoryQuery {
            limit: Some(2),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        first
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        expected_ids[..2].to_vec()
    );
    assert!(first.has_more);
    assert_eq!(first.next_after_message_id, Some(expected_ids[1].clone()));

    let second = filter_history(
        &history,
        &HistoryQuery {
            after_message_id: Some(expected_ids[1].clone()),
            limit: Some(2),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        second
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        expected_ids[2..4].to_vec()
    );
    assert!(second.has_more);
    assert_eq!(second.next_after_message_id, Some(expected_ids[3].clone()));

    let tail = filter_history(
        &history,
        &HistoryQuery {
            after_message_id: Some(expected_ids[3].clone()),
            limit: Some(2),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(tail.messages.len(), 1);
    assert_eq!(tail.messages[0].id, expected_ids[4]);
    assert!(!tail.has_more);
    assert!(tail.next_after_message_id.is_none());

    let missing_anchor = filter_history(
        &history,
        &HistoryQuery {
            after_message_id: Some(g.next_message_id()),
            ..HistoryQuery::default()
        },
    );
    assert!(missing_anchor.messages.is_empty());
    assert!(!missing_anchor.has_more);

    let single = filter_history(
        &history,
        &HistoryQuery {
            message_id: Some(expected_ids[2].clone()),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(single.messages.len(), 1);
    assert_eq!(single.messages[0].id, expected_ids[2]);

    let window = filter_history(
        &history,
        &HistoryQuery {
            char_offset: 3,
            max_chars: Some(5),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(window.text, "m1\nm2");
    assert_eq!(window.char_offset, 3);
    assert_eq!(window.total_chars, 14);
    assert_eq!(window.next_char_offset, Some(8));

    let snapshot = HistorySnapshot {
        thread_id: thread_id.clone(),
        page: first,
    };
    assert_eq!(snapshot.thread_id, thread_id);
    assert_eq!(snapshot.page.messages.len(), 2);
}

#[test]
fn filter_history_turn_scope_uses_turn_events() {
    let g = generator();
    let thread_id = g.next_thread_id();
    let bot_id = g.next_bot_id();
    let turn_id = g.next_turn_id();
    let m0 = text_message(&g, &thread_id, "m0");
    let m1 = text_message(&g, &thread_id, "m1");
    let m2 = text_message(&g, &thread_id, "m2");
    let m3 = text_message(&g, &thread_id, "m3");
    let call_id = g.next_tool_call_id();
    let m4 = Message::from_parts(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::Tool {
            name: "fake_echo".to_owned(),
        },
        None,
        vec![ContentBlock::tool_result(
            call_id.clone(),
            "result",
            false,
            Provenance::Tool {
                name: "fake_echo".to_owned(),
            },
        )],
        false,
        call_id.as_str(),
        None,
        Timestamp::from_unix_millis(8),
    );
    let root_events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(7),
            EventPayload::ModelRequested(ModelRequestedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: m2.id.clone(),
                reply_message_id: m3.id.clone(),
                message_ids: vec![m0.id.clone(), m1.id.clone(), m2.id.clone()],
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(7),
            EventPayload::ToolCallStarted(ToolCallStartedPayload {
                call_id: call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: m3.id.clone(),
                provider_call_id: None,
                tool_name: "fake_echo".to_owned(),
                input: JsonValue::from("input"),
                idempotency_key: "key".to_owned(),
                attempt: 1,
            }),
        ),
    ];
    let root = Arc::new(HistorySegment::new(
        g.next_segment_id(),
        thread_id.clone(),
        None,
        root_events,
        vec![m0.clone(), m1.clone(), m2.clone(), m3.clone()],
    ));
    let child = HistorySegment::append_child(
        &root,
        g.next_segment_id(),
        thread_id.clone(),
        vec![EventEnvelope::for_thread(
            bot_id,
            thread_id.clone(),
            Timestamp::from_unix_millis(8),
            EventPayload::MessageAppended(m4.clone()),
        )],
        vec![m4.clone()],
    );
    let history = LogicalHistory::from_segment(child);
    let scoped = filter_history(
        &history,
        &HistoryQuery {
            turn_id: Some(turn_id),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        scoped
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        vec![m2.id.clone(), m3.id.clone(), m4.id.clone()]
    );
    let empty = filter_history(
        &history,
        &HistoryQuery {
            turn_id: Some(g.next_turn_id()),
            ..HistoryQuery::default()
        },
    );
    assert!(empty.messages.is_empty());
}

#[test]
fn filter_history_anchor_windows_turn_context_and_backward_paging_inv_mem_19() {
    // INV-MEM-19: the single pure filter_history provides around-anchor
    // context windows, turn anchors with context across turns/segments,
    // directional paging flags, and non-truncating character windows.
    let g = generator();
    let thread_id = g.next_thread_id();
    let bot_id = g.next_bot_id();
    let texts = ["m0", "m1", "m2", "m3", "m4"];
    let messages: Vec<Message> = texts
        .iter()
        .map(|text| text_message(&g, &thread_id, text))
        .collect();
    let ids: Vec<MessageId> = messages.iter().map(|m| m.id.clone()).collect();
    let turn_id = g.next_turn_id();
    let root = Arc::new(HistorySegment::new(
        g.next_segment_id(),
        thread_id.clone(),
        None,
        vec![appended_event(&g, &thread_id, &messages[0])],
        vec![messages[0].clone(), messages[1].clone()],
    ));
    let child = HistorySegment::append_child(
        &root,
        g.next_segment_id(),
        thread_id.clone(),
        vec![
            appended_event(&g, &thread_id, &messages[2]),
            EventEnvelope::for_thread(
                bot_id,
                thread_id.clone(),
                Timestamp::from_unix_millis(7),
                EventPayload::ModelRequested(ModelRequestedPayload {
                    turn_id: turn_id.clone(),
                    trigger_message_id: messages[2].id.clone(),
                    reply_message_id: messages[3].id.clone(),
                    message_ids: vec![messages[2].id.clone()],
                }),
            ),
            appended_event(&g, &thread_id, &messages[3]),
            appended_event(&g, &thread_id, &messages[4]),
        ],
        vec![
            messages[2].clone(),
            messages[3].clone(),
            messages[4].clone(),
        ],
    );
    let history = LogicalHistory::from_segment(child);

    let middle = filter_history(
        &history,
        &HistoryQuery {
            message_id: Some(ids[1].clone()),
            before: Some(2),
            after: Some(1),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        middle
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        ids[0..3].to_vec()
    );
    assert!(!middle.has_more_before);
    assert!(middle.has_more_after);
    assert!(middle.has_more);
    assert!(middle.prev_before_message_id.is_none());
    assert_eq!(middle.next_after_message_id, Some(ids[2].clone()));

    let tail = filter_history(
        &history,
        &HistoryQuery {
            message_id: Some(ids[4].clone()),
            before: Some(1),
            after: Some(2),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        tail.messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        ids[3..5].to_vec()
    );
    assert!(tail.has_more_before);
    assert!(!tail.has_more_after);
    assert_eq!(tail.prev_before_message_id, Some(ids[3].clone()));

    let single = filter_history(
        &history,
        &HistoryQuery {
            message_id: Some(ids[2].clone()),
            before: Some(0),
            after: Some(0),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(single.messages.len(), 1);
    assert_eq!(single.messages[0].id, ids[2]);
    assert!(single.has_more_before);
    assert!(single.has_more_after);

    let latest = filter_history(
        &history,
        &HistoryQuery {
            before: Some(1),
            after: Some(5),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        latest
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        ids[3..5].to_vec()
    );
    assert!(latest.has_more_before);
    assert!(!latest.has_more_after);

    let turn_context = filter_history(
        &history,
        &HistoryQuery {
            turn_id: Some(turn_id),
            before: Some(1),
            after: Some(1),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        turn_context
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        ids[1..5].to_vec()
    );
    assert!(turn_context.has_more_before);
    assert!(!turn_context.has_more_after);

    let backward = filter_history(
        &history,
        &HistoryQuery {
            before_message_id: Some(ids[3].clone()),
            limit: Some(2),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(
        backward
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect::<Vec<_>>(),
        ids[1..3].to_vec()
    );
    assert!(backward.has_more_before);
    assert!(backward.has_more_after);
    assert_eq!(backward.prev_before_message_id, Some(ids[1].clone()));
    assert_eq!(backward.next_after_message_id, Some(ids[2].clone()));

    let missing = filter_history(
        &history,
        &HistoryQuery {
            message_id: Some(g.next_message_id()),
            before: Some(1),
            after: Some(1),
            ..HistoryQuery::default()
        },
    );
    assert!(missing.messages.is_empty());
    assert!(!missing.has_more_before);
    assert!(!missing.has_more_after);

    let chars = filter_history(
        &history,
        &HistoryQuery {
            message_id: Some(ids[1].clone()),
            before: Some(0),
            after: Some(1),
            char_offset: 1,
            max_chars: Some(4),
            ..HistoryQuery::default()
        },
    );
    assert_eq!(chars.messages.len(), 2);
    assert_eq!(chars.text, "1\nm2");
    assert_eq!(chars.char_offset, 1);
    assert_eq!(chars.total_chars, 5);
    assert_eq!(chars.next_char_offset, None);
}

#[test]
fn with_thread_id_returns_lazy_view_without_mutating_original() {
    let g = generator();
    let source_thread = g.next_thread_id();
    let viewer = g.next_thread_id();
    let message = text_message(&g, &source_thread, "shared");
    let original = message.clone();
    let view = message.with_thread_id(viewer.clone());
    assert_eq!(message.thread_id, source_thread);
    assert_eq!(message, original);
    assert_eq!(view.thread_id, viewer);
    assert_eq!(view.id, message.id);
    assert_eq!(view.content, message.content);
    assert_eq!(view.source, message.source);
}
