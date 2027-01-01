#![allow(missing_docs)]

mod support;

use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use std::sync::Arc;
use support::*;

fn response_step(text: &str) -> MockStep {
    MockStep::new(MockOutcome::response(
        [text.to_string()],
        FinishReason::Stop,
    ))
}

#[test]
fn inv_hist_1_inv_hist_2_segments_are_immutable_and_form_single_parent_chain() {
    // INV-HIST-1: created segments are immutable Arc-shared data.
    // INV-HIST-2: own segments form a single linear parent chain without cycles.
    let driver = RecordingDriver::new(MockScript::new(vec![
        response_step("one"),
        response_step("two"),
        response_step("three"),
    ]));
    let host = TestHost::new(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (observer, settled_rx) = settled_observer();
    let hooks = ThreadHooks {
        lifecycle_observers: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..ThreadHooks::default()
    };
    let thread = make_root_thread(&host, Arc::clone(&driver) as Arc<dyn ModelDriver>, hooks);
    let head0 = thread.chain_head().unwrap();
    let head0_id = head0.id.clone();
    let head0_events = head0.events.clone();
    let head0_messages = head0.messages.clone();
    let head0_events_len = head0_events.len();
    let head0_messages_len = head0_messages.len();

    let item1 = make_item(&host, "a", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item1).expect("enqueue a");
    let _ = recv_timeout(&settled_rx, 5000).expect("settled a");
    let head1 = thread.chain_head().unwrap();
    assert!(!Arc::ptr_eq(&head0, &head1));
    // Old segment is unchanged after appending children.
    assert_eq!(head0.id, head0_id);
    assert_eq!(head0.events.len(), head0_events_len);
    assert_eq!(head0.messages.len(), head0_messages_len);
    assert!(Arc::ptr_eq(&head0.events, &head0_events));
    assert!(Arc::ptr_eq(&head0.messages, &head0_messages));

    // Chain is linear: each segment has at most one parent; no cycles; ends at None.
    let history = thread.logical_history();
    let segments = history.segments();
    assert!(segments.len() >= 2);
    for index in 0..segments.len() - 1 {
        let child = &segments[index + 1];
        let parent = child.parent.as_ref().expect("non-root segment has parent");
        assert!(Arc::ptr_eq(parent, &segments[index]));
    }
    assert!(segments[0].parent.is_none());
    assert!(Arc::ptr_eq(segments.first().unwrap(), &head0));
    assert!(Arc::ptr_eq(segments.last().unwrap(), &head1));
    let mut seen = std::collections::BTreeSet::new();
    for segment in segments {
        assert!(seen.insert(segment.id.clone()), "segment cycle or fork");
    }

    // Subsequent appends continue the single chain and never mutate head1.
    let head1_events_ptr = head1.events.clone();
    let head1_messages_ptr = head1.messages.clone();
    let head1_events_len = head1.events.len();
    let head1_messages_len = head1.messages.len();
    let item2 = make_item(&host, "b", Delivery::Steer, true);
    thread.enqueue_inbox_sync(item2).expect("enqueue b");
    let _ = recv_timeout(&settled_rx, 5000).expect("settled b");
    let head2 = thread.chain_head().unwrap();
    assert!(!Arc::ptr_eq(&head1, &head2));
    // head1 remains an ancestor and unchanged.
    let history2 = thread.logical_history();
    let ids: Vec<_> = history2
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect();
    assert!(ids.contains(&head1.id));
    assert!(Arc::ptr_eq(&head1.events, &head1_events_ptr));
    assert!(Arc::ptr_eq(&head1.messages, &head1_messages_ptr));
    assert_eq!(head1.events.len(), head1_events_len);
    assert_eq!(head1.messages.len(), head1_messages_len);
}
