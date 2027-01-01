//! Memory subsystem bookkeeping unit tests.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::subsystem::{CoreState, clear_bot_collect_tracking};
use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator, ThreadId};

#[test]
fn bot_deleted_only_removes_target_bot_correction_blocks() {
    // Deleting one bot must not clear correction context blocks of other bots.
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_a = ids.next_bot_id();
    let bot_b = ids.next_bot_id();
    let task_a = ids.next_thread_id();
    let task_b = ids.next_thread_id();
    let mut state = CoreState::new();
    state
        .collect_by_task
        .insert(task_a.clone(), (bot_a.clone(), 1));
    state
        .collect_by_task
        .insert(task_b.clone(), (bot_b.clone(), 2));
    state.corrections.insert(task_a.clone(), "fix a".to_owned());
    state.corrections.insert(task_b.clone(), "fix b".to_owned());
    clear_bot_collect_tracking(&mut state, &bot_b, std::slice::from_ref(&task_b));
    assert_eq!(
        state.corrections.get(&task_a).map(String::as_str),
        Some("fix a")
    );
    assert!(!state.corrections.contains_key(&task_b));
    assert!(state.collect_by_task.contains_key(&task_a));
    assert!(!state.collect_by_task.contains_key(&task_b));

    // Extra task ids (for example closing jobs) are also limited to the target.
    let extra: ThreadId = ids.next_thread_id();
    let other: BotId = ids.next_bot_id();
    let mut state2 = CoreState::new();
    state2.corrections.insert(extra.clone(), "fixed".to_owned());
    state2.corrections.insert(task_a.clone(), "keep".to_owned());
    clear_bot_collect_tracking(&mut state2, &other, std::slice::from_ref(&extra));
    assert!(!state2.corrections.contains_key(&extra));
    assert_eq!(
        state2.corrections.get(&task_a).map(String::as_str),
        Some("keep")
    );
}
