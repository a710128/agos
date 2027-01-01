//! Deep/wide deterministic scale tests for iterative traversal and O(1) removal.
//!
//! Invariants: INV-BOT-1, INV-BOT-3, INV-BOT-4.

mod support;

use agos_bot::{
    BotDirectory, BotRecord, PersistedState, PersistedThreadState, ThreadKind, ThreadMeta,
    cmp_thread_id, plan_restart_convergence,
};
use agos_domain::TaskTag;
use agos_thread::{Durability, LifecycleState};
use support::{Ids, register_active_bot, root};

#[test]
fn deep_chain_1000_uses_iterative_traversal_inv_bot_1() {
    // INV-BOT-1: plans are error-free, deterministic, and converge on deep trees.
    const DEPTH: usize = 1000;
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());

    let mut chain = Vec::with_capacity(DEPTH);
    for _ in 0..DEPTH {
        chain.push(ids.thread());
    }
    root(&mut directory, &bot_id, chain[0].clone(), 100);
    for idx in 1..DEPTH {
        directory
            .register_thread(ThreadMeta::subthread(
                bot_id.clone(),
                chain[idx].clone(),
                chain[idx - 1].clone(),
                100,
            ))
            .expect("deep child registration");
    }

    let terminate = directory.plan_terminate(&chain[0]);
    assert_eq!(terminate.len(), DEPTH);
    for (idx, item) in terminate.iter().enumerate() {
        assert_eq!(item.thread_id, chain[idx]);
        assert_eq!(item.action, agos_bot::CascadeAction::Terminate);
    }
    assert_eq!(terminate.len(), DEPTH);

    let delete = directory.plan_delete(&chain[0]);
    assert_eq!(delete.len(), DEPTH);
    for (idx, item) in delete.iter().enumerate() {
        assert_eq!(item.thread_id, chain[idx]);
        assert_eq!(item.action, agos_bot::CascadeAction::Delete);
    }

    let bot_plan = directory.plan_delete_bot(&bot_id);
    assert!(bot_plan.publishes_bot_deleted());
    assert_eq!(bot_plan.thread_count(), DEPTH);
    let entries: Vec<_> = bot_plan.thread_entries().cloned().collect();
    for (idx, item) in entries.iter().enumerate() {
        assert_eq!(item.thread_id, chain[idx]);
    }

    // Restart convergence walks the same deep chain without recursion.
    let persisted = PersistedState {
        bots: vec![BotRecord::new(bot_id.clone())],
        threads: chain
            .iter()
            .enumerate()
            .map(|(idx, thread_id)| PersistedThreadState {
                bot_id: bot_id.clone(),
                thread_id: thread_id.clone(),
                parent: if idx == 0 {
                    None
                } else {
                    Some(chain[idx - 1].clone())
                },
                priority: 100,
                kind: if idx == 0 {
                    ThreadKind::Root
                } else {
                    ThreadKind::Subthread
                },
                status: if idx == 0 {
                    LifecycleState::Deleted
                } else {
                    LifecycleState::Active
                },
            })
            .collect(),
    };
    let plans = plan_restart_convergence(&persisted);
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].len(), DEPTH - 1);
    let expected: Vec<_> = chain[1..].to_vec();
    assert_eq!(plans[0].thread_ids().cloned().collect::<Vec<_>>(), expected);
    for item in plans[0].iter() {
        assert_eq!(item.action, agos_bot::CascadeAction::Delete);
    }
}

#[test]
fn wide_tree_sibling_sorting_is_stable_inv_bot_1() {
    // INV-BOT-1: sibling ordering is deterministic plain id string order.
    const CHILDREN: usize = 1000;
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    let root_id = ids.thread();
    let mut children: Vec<_> = (0..CHILDREN).map(|_| ids.thread()).collect();
    children.sort_by(cmp_thread_id);
    root(&mut directory, &bot_id, root_id.clone(), 100);
    for child in children.iter().rev() {
        directory
            .register_thread(ThreadMeta::subthread(
                bot_id.clone(),
                child.clone(),
                root_id.clone(),
                100,
            ))
            .unwrap();
    }
    let plan = directory.plan_delete(&root_id);
    assert_eq!(plan.len(), CHILDREN + 1);
    assert_eq!(plan.entries[0].thread_id, root_id);
    let planned_children: Vec<_> = plan.entries[1..]
        .iter()
        .map(|item| item.thread_id.clone())
        .collect();
    assert_eq!(planned_children, children);
    assert_eq!(directory.plan_delete(&root_id), plan);
}

#[test]
fn ephemeral_remove_many_leaves_inv_bot_3() {
    // INV-BOT-3: ephemeral removal touches O(1) map/adjacency entries and leaves
    // no tombstone or plan residue.
    const LEAVES: usize = 1000;
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    let root_id = ids.thread();
    root(&mut directory, &bot_id, root_id.clone(), 100);
    let leaves: Vec<_> = (0..LEAVES).map(|_| ids.thread()).collect();
    for leaf in &leaves {
        directory
            .register_thread(ThreadMeta::task(
                bot_id.clone(),
                leaf.clone(),
                Some(root_id.clone()),
                200,
                Some(TaskTag::new("recall")),
                Durability::Ephemeral,
            ))
            .unwrap();
    }
    assert_eq!(directory.bot_threads(&bot_id).len(), LEAVES + 1);
    for leaf in &leaves {
        assert!(directory.remove_thread(leaf));
        assert!(!directory.remove_thread(leaf));
        assert!(directory.thread(leaf).is_none());
    }
    assert_eq!(directory.bot_threads(&bot_id), vec![root_id.clone()]);
    assert!(directory.children(&root_id).is_empty());
    let bot_plan = directory.plan_delete_bot(&bot_id);
    assert_eq!(bot_plan.thread_count(), 1);
    assert_eq!(
        bot_plan
            .thread_entries()
            .next()
            .map(|entry| entry.thread_id.clone()),
        Some(root_id)
    );
}
