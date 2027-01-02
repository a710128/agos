//! Memory subsystem bookkeeping unit tests.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::subsystem::{CoreState, clear_bot_collect_tracking};
use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator, ThreadId};

#[test]
fn bot_deleted_only_removes_target_bot_collect_tracking() {
    // Deleting one bot must not clear task tracking of other bots.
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
    clear_bot_collect_tracking(&mut state, &bot_b, std::slice::from_ref(&task_b));
    assert!(state.collect_by_task.contains_key(&task_a));
    assert!(!state.collect_by_task.contains_key(&task_b));

    // Extra task ids (for example closing jobs) are also limited to the target.
    let extra: ThreadId = ids.next_thread_id();
    let other: BotId = ids.next_bot_id();
    let mut state2 = CoreState::new();
    state2.collect_by_task.insert(extra.clone(), (other, 3));
    state2.collect_by_task.insert(task_a.clone(), (bot_a, 4));
    clear_bot_collect_tracking(&mut state2, &bot_b, std::slice::from_ref(&extra));
    assert!(state2.collect_by_task.contains_key(&extra));
    assert!(state2.collect_by_task.contains_key(&task_a));
}
