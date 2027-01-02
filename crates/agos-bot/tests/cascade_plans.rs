//! Deterministic cascade plans, Bot deletion order, and restart convergence tests.
//!
//! Invariants: INV-BOT-1, INV-BOT-4.

mod support;

use agos_bot::{
    BotCascadeStep, BotDirectory, BotRecord, BotStatus, BotThreadHost, CascadeAction, CloseOp,
    CloseRequest, PersistedState, PersistedThreadState, ThreadKind, ThreadMeta, cascade_action_for,
    plan_restart_convergence,
};
use agos_domain::{BotId, TaskTag, ThreadId};
use agos_thread::{Durability, LifecycleState};
use std::sync::{Arc, Mutex};
use support::{Ids, register_active_bot, root, subthread};

fn entry(thread_id: &ThreadId, action: CascadeAction) -> (String, CascadeAction) {
    (thread_id.as_str().to_owned(), action)
}

fn plan_pairs(plan: &agos_bot::CascadePlan) -> Vec<(String, CascadeAction)> {
    plan.entries
        .iter()
        .map(|item| entry(&item.thread_id, item.action))
        .collect()
}

#[test]
fn plan_terminate_preorder_sorted_detached_survives_and_empty_cases_inv_bot_1() {
    // INV-BOT-1: no errors, idempotent, always converges; INV-BOT-4: subthreads cascade.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());

    // Allocate ids in ascending order so plain string order is predictable.
    let r1 = ids.thread();
    let r2 = ids.thread();
    let c_a = ids.thread();
    let c_b = ids.thread();
    let c_grand = ids.thread();
    let detached = ids.thread();
    let r2_child = ids.thread();

    root(&mut directory, &bot_id, r1.clone(), 100);
    root(&mut directory, &bot_id, r2.clone(), 100);
    // Register children out of id order to prove deterministic sorting.
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            c_b.clone(),
            Some(r1.clone()),
            120,
            Some(TaskTag::new("recall")),
            Durability::Durable,
        ))
        .unwrap();
    subthread(&mut directory, &bot_id, c_a.clone(), &r1, 100);
    subthread(&mut directory, &bot_id, c_grand.clone(), &c_a, 100);
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            detached.clone(),
            None,
            200,
            Some(TaskTag::new("collector")),
            Durability::Ephemeral,
        ))
        .unwrap();
    subthread(&mut directory, &bot_id, r2_child.clone(), &r2, 100);

    let plan = directory.plan_terminate(&r1);
    assert_eq!(
        plan_pairs(&plan),
        vec![
            entry(&r1, CascadeAction::Terminate),
            entry(&c_a, CascadeAction::Terminate),
            entry(&c_grand, CascadeAction::Terminate),
            entry(&c_b, CascadeAction::Terminate),
        ]
    );
    assert!(!plan.contains(&detached));
    assert!(!plan.contains(&r2));
    assert!(!plan.contains(&r2_child));
    assert_eq!(
        directory.plan_terminate(&r1),
        plan,
        "pure repeated call is stable"
    );

    let unknown = ids.thread();
    assert!(directory.plan_terminate(&unknown).is_empty());

    // Terminating the root makes repeated plans empty (idempotent convergence).
    for target in [&r1, &c_a, &c_grand, &c_b] {
        assert!(directory.set_thread_status(target, LifecycleState::Terminated));
    }
    assert!(directory.plan_terminate(&r1).is_empty());
    assert!(directory.set_thread_status(&r1, LifecycleState::Deleted));
    assert!(directory.plan_terminate(&r1).is_empty());
}

#[test]
fn plan_delete_upgrades_tombstones_and_skips_deleted_inv_bot_1() {
    // INV-BOT-1: tombstone upgrades, Deleted never changes, no error returns.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());

    let root_id = ids.thread();
    let terminated_child = ids.thread();
    let active_child = ids.thread();
    let deleted_child = ids.thread();
    let child_under_terminated = ids.thread();
    let child_under_deleted = ids.thread();
    let detached = ids.thread();

    root(&mut directory, &bot_id, root_id.clone(), 100);
    subthread(
        &mut directory,
        &bot_id,
        terminated_child.clone(),
        &root_id,
        100,
    );
    subthread(&mut directory, &bot_id, active_child.clone(), &root_id, 100);
    subthread(
        &mut directory,
        &bot_id,
        deleted_child.clone(),
        &root_id,
        100,
    );
    subthread(
        &mut directory,
        &bot_id,
        child_under_terminated.clone(),
        &terminated_child,
        100,
    );
    subthread(
        &mut directory,
        &bot_id,
        child_under_deleted.clone(),
        &deleted_child,
        100,
    );
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            detached.clone(),
            None,
            200,
            Some(TaskTag::new("tidy")),
            Durability::Ephemeral,
        ))
        .unwrap();
    assert!(directory.set_thread_status(&terminated_child, LifecycleState::Terminated));
    assert!(directory.set_thread_status(&deleted_child, LifecycleState::Deleted));

    let plan = directory.plan_delete(&root_id);
    assert_eq!(
        plan_pairs(&plan),
        vec![
            entry(&root_id, CascadeAction::Delete),
            entry(&terminated_child, CascadeAction::Delete),
            entry(&child_under_terminated, CascadeAction::Delete),
            entry(&active_child, CascadeAction::Delete),
            entry(&child_under_deleted, CascadeAction::Delete),
        ]
    );
    assert!(!plan.contains(&deleted_child), "Deleted nodes are skipped");
    assert!(!plan.contains(&detached));
    assert_eq!(directory.plan_delete(&root_id), plan);

    let sub_plan = directory.plan_delete(&terminated_child);
    assert_eq!(
        plan_pairs(&sub_plan),
        vec![
            entry(&terminated_child, CascadeAction::Delete),
            entry(&child_under_terminated, CascadeAction::Delete),
        ]
    );
    assert!(directory.plan_delete(&deleted_child).is_empty());
    assert!(directory.plan_delete(&ids.thread()).is_empty());

    assert!(directory.set_thread_status(&root_id, LifecycleState::Deleted));
    assert!(directory.plan_delete(&root_id).is_empty());

    // Explicit action/upgrade table.
    assert_eq!(
        cascade_action_for(LifecycleState::Active, LifecycleState::Terminated),
        Some(CascadeAction::Terminate)
    );
    assert_eq!(
        cascade_action_for(LifecycleState::Active, LifecycleState::Deleted),
        Some(CascadeAction::Delete)
    );
    assert_eq!(
        cascade_action_for(LifecycleState::Terminated, LifecycleState::Deleted),
        Some(CascadeAction::Delete)
    );
    assert_eq!(
        cascade_action_for(LifecycleState::Terminated, LifecycleState::Terminated),
        None
    );
    assert_eq!(
        cascade_action_for(LifecycleState::Deleted, LifecycleState::Deleted),
        None
    );
    assert_eq!(
        cascade_action_for(LifecycleState::Deleted, LifecycleState::Terminated),
        None
    );
}

#[test]
fn plan_delete_bot_publishes_deleted_then_forest_preorder_inv_bot_1_4() {
    // INV-BOT-1 + INV-BOT-4: bot.deleted first, then all roots including detached.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let other_bot = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    register_active_bot(&mut directory, other_bot.clone());

    let r_a = ids.thread();
    let r_b = ids.thread();
    let a_c1 = ids.thread();
    let a_c2 = ids.thread();
    let a_c3 = ids.thread();
    let a_c3_g = ids.thread();
    let b_c1 = ids.thread();
    let detached = ids.thread();
    let other_root = ids.thread();

    root(&mut directory, &bot_id, r_a.clone(), 100);
    root(&mut directory, &bot_id, r_b.clone(), 100);
    root(&mut directory, &other_bot, other_root.clone(), 128);
    subthread(&mut directory, &bot_id, a_c1.clone(), &r_a, 100);
    subthread(&mut directory, &bot_id, a_c2.clone(), &r_a, 100);
    subthread(&mut directory, &bot_id, a_c3.clone(), &r_a, 100);
    subthread(&mut directory, &bot_id, a_c3_g.clone(), &a_c3, 100);
    subthread(&mut directory, &bot_id, b_c1.clone(), &r_b, 100);
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            detached.clone(),
            None,
            200,
            Some(TaskTag::new("collector")),
            Durability::Ephemeral,
        ))
        .unwrap();
    assert!(directory.set_thread_status(&a_c2, LifecycleState::Terminated));
    assert!(directory.set_thread_status(&a_c3, LifecycleState::Deleted));

    let plan = directory.plan_delete_bot(&bot_id);
    assert_eq!(
        plan.steps,
        vec![
            BotCascadeStep::PublishBotDeleted {
                bot_id: bot_id.clone()
            },
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: r_a.clone(),
                action: CascadeAction::Delete,
            }),
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: a_c1.clone(),
                action: CascadeAction::Delete,
            }),
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: a_c2.clone(),
                action: CascadeAction::Delete,
            }),
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: a_c3_g.clone(),
                action: CascadeAction::Delete,
            }),
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: r_b.clone(),
                action: CascadeAction::Delete,
            }),
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: b_c1.clone(),
                action: CascadeAction::Delete,
            }),
            BotCascadeStep::Thread(agos_bot::CascadeEntry {
                thread_id: detached.clone(),
                action: CascadeAction::Delete,
            }),
        ]
    );
    assert!(plan.publishes_bot_deleted());
    assert_eq!(plan.thread_count(), 7);
    assert!(
        !plan
            .thread_entries()
            .any(|item| item.thread_id == a_c3 || item.thread_id == other_root)
    );
    assert_eq!(
        directory.plan_delete_bot(&bot_id),
        plan,
        "pure and repeatable"
    );
    assert_eq!(directory.bot(&bot_id).unwrap().status, BotStatus::Active);

    // Active bot with no threads still publishes bot.deleted, then converges empty.
    let empty_bot = ids.bot();
    register_active_bot(&mut directory, empty_bot.clone());
    let empty_plan = directory.plan_delete_bot(&empty_bot);
    assert_eq!(
        empty_plan.steps,
        vec![BotCascadeStep::PublishBotDeleted {
            bot_id: empty_bot.clone()
        }]
    );

    // Unknown and already-deleted bots produce empty plans.
    assert!(directory.plan_delete_bot(&ids.bot()).is_empty());
    assert!(!directory.plan_delete_bot(&bot_id).is_empty());
    assert!(directory.mark_bot_deleted(&bot_id));
    assert!(directory.plan_delete_bot(&bot_id).is_empty());
}

#[test]
fn restart_convergence_deleted_bot_closes_forest_including_detached_inv_bot_4() {
    // INV-BOT-4: restart convergence continues from persisted tombstones.
    let ids = Ids::new();
    let deleted_bot = ids.bot();
    let active_bot = ids.bot();
    let root_id = ids.thread();
    let child_a = ids.thread();
    let child_b = ids.thread();
    let child_b_g = ids.thread();
    let detached = ids.thread();
    let active_root = ids.thread();

    let state = PersistedState {
        bots: vec![
            BotRecord {
                bot_id: deleted_bot.clone(),
                name: Some("gone".to_owned()),
                priority: 128,
                status: BotStatus::Deleted,
                plugins: Vec::new(),
            },
            BotRecord::new(active_bot.clone()),
        ],
        threads: vec![
            PersistedThreadState {
                bot_id: deleted_bot.clone(),
                thread_id: root_id.clone(),
                parent: None,
                priority: 100,
                kind: ThreadKind::Root,
                status: LifecycleState::Active,
            },
            PersistedThreadState {
                bot_id: deleted_bot.clone(),
                thread_id: child_a.clone(),
                parent: Some(root_id.clone()),
                priority: 100,
                kind: ThreadKind::Subthread,
                status: LifecycleState::Terminated,
            },
            PersistedThreadState {
                bot_id: deleted_bot.clone(),
                thread_id: child_b.clone(),
                parent: Some(root_id.clone()),
                priority: 100,
                kind: ThreadKind::Subthread,
                status: LifecycleState::Deleted,
            },
            PersistedThreadState {
                bot_id: deleted_bot.clone(),
                thread_id: child_b_g.clone(),
                parent: Some(child_b.clone()),
                priority: 100,
                kind: ThreadKind::Subthread,
                status: LifecycleState::Active,
            },
            PersistedThreadState {
                bot_id: deleted_bot.clone(),
                thread_id: detached.clone(),
                parent: None,
                priority: 200,
                kind: ThreadKind::Task {
                    tag: Some(TaskTag::new("collector")),
                    durability: Durability::Ephemeral,
                },
                status: LifecycleState::Active,
            },
            PersistedThreadState {
                bot_id: active_bot.clone(),
                thread_id: active_root.clone(),
                parent: None,
                priority: 100,
                kind: ThreadKind::Root,
                status: LifecycleState::Active,
            },
        ],
    };

    let plans = plan_restart_convergence(&state);
    assert_eq!(plans.len(), 1);
    assert_eq!(
        plan_pairs(&plans[0]),
        vec![
            entry(&root_id, CascadeAction::Delete),
            entry(&child_a, CascadeAction::Delete),
            entry(&child_b_g, CascadeAction::Delete),
            entry(&detached, CascadeAction::Delete),
        ]
    );
    assert!(!plans[0].contains(&child_b));
    assert!(!plans[0].contains(&active_root));
    assert_eq!(state.restart_convergence(), plans);

    // Apply planned statuses and verify convergence is complete and idempotent.
    let mut converged = state.clone();
    for thread in &mut converged.threads {
        if plans[0].contains(&thread.thread_id) {
            thread.status = LifecycleState::Deleted;
        }
    }
    assert!(plan_restart_convergence(&converged).is_empty());
}

#[test]
fn restart_convergence_tombstoned_sources_respect_ownership_and_detached_inv_bot_4() {
    // INV-BOT-4: source tombstones cascade to SourceSubthread only; detached survives.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let source_deleted = ids.thread();
    let source_terminated = ids.thread();
    let plain_root = ids.thread();
    let detached = ids.thread();
    let sd_active = ids.thread();
    let sd_terminated = ids.thread();
    let sd_deleted = ids.thread();
    let sd_deleted_active = ids.thread();
    let st_active = ids.thread();
    let st_terminated = ids.thread();
    let st_deleted = ids.thread();
    let st_deleted_active = ids.thread();
    let plain_child = ids.thread();

    let thread = |thread_id: &ThreadId,
                  parent: Option<&ThreadId>,
                  kind: ThreadKind,
                  status: LifecycleState| PersistedThreadState {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        parent: parent.cloned(),
        priority: 100,
        kind,
        status,
    };
    let sub = || ThreadKind::Subthread;
    let state = PersistedState {
        bots: vec![BotRecord::new(bot_id.clone())],
        threads: vec![
            thread(
                &source_deleted,
                None,
                ThreadKind::Root,
                LifecycleState::Deleted,
            ),
            thread(
                &source_terminated,
                None,
                ThreadKind::Root,
                LifecycleState::Terminated,
            ),
            thread(&plain_root, None, ThreadKind::Root, LifecycleState::Active),
            thread(
                &detached,
                None,
                ThreadKind::Task {
                    tag: Some(TaskTag::new("tidy")),
                    durability: Durability::Ephemeral,
                },
                LifecycleState::Active,
            ),
            thread(
                &sd_active,
                Some(&source_deleted),
                sub(),
                LifecycleState::Active,
            ),
            thread(
                &sd_terminated,
                Some(&source_deleted),
                sub(),
                LifecycleState::Terminated,
            ),
            thread(
                &sd_deleted,
                Some(&source_deleted),
                sub(),
                LifecycleState::Deleted,
            ),
            thread(
                &sd_deleted_active,
                Some(&sd_deleted),
                sub(),
                LifecycleState::Active,
            ),
            thread(
                &st_active,
                Some(&source_terminated),
                sub(),
                LifecycleState::Active,
            ),
            thread(
                &st_terminated,
                Some(&source_terminated),
                sub(),
                LifecycleState::Terminated,
            ),
            thread(
                &st_deleted,
                Some(&source_terminated),
                sub(),
                LifecycleState::Deleted,
            ),
            thread(
                &st_deleted_active,
                Some(&st_deleted),
                sub(),
                LifecycleState::Active,
            ),
            thread(
                &plain_child,
                Some(&plain_root),
                sub(),
                LifecycleState::Active,
            ),
        ],
    };

    let plans = plan_restart_convergence(&state);
    assert_eq!(plans.len(), 2, "one plan per top-most tombstoned source");
    assert_eq!(
        plan_pairs(&plans[0]),
        vec![
            entry(&sd_active, CascadeAction::Delete),
            entry(&sd_terminated, CascadeAction::Delete),
            entry(&sd_deleted_active, CascadeAction::Delete),
        ]
    );
    assert_eq!(
        plan_pairs(&plans[1]),
        vec![
            entry(&st_active, CascadeAction::Terminate),
            entry(&st_deleted_active, CascadeAction::Delete),
        ]
    );
    for plan in &plans {
        assert!(!plan.contains(&source_deleted));
        assert!(!plan.contains(&source_terminated));
        assert!(!plan.contains(&plain_root));
        assert!(!plan.contains(&detached));
        assert!(!plan.contains(&sd_deleted));
        assert!(!plan.contains(&st_terminated));
    }
    assert_eq!(
        plan_restart_convergence(&state),
        plans,
        "deterministic output"
    );

    let mut converged = state.clone();
    for thread in &mut converged.threads {
        match (thread.status, thread.thread_id.as_str()) {
            (LifecycleState::Active, id)
                if id == sd_active.as_str()
                    || id == sd_deleted_active.as_str()
                    || id == sd_terminated.as_str() =>
            {
                thread.status = LifecycleState::Deleted;
            }
            (LifecycleState::Active, id) if id == st_active.as_str() => {
                thread.status = LifecycleState::Terminated;
            }
            _ => {}
        }
        if plans.iter().any(|plan| plan.contains(&thread.thread_id)) {
            // Apply the planned action per entry.
            for plan in &plans {
                for item in plan.iter() {
                    if item.thread_id == thread.thread_id {
                        thread.status = item.action.target_status();
                    }
                }
            }
        }
    }
    assert!(plan_restart_convergence(&converged).is_empty());
}

#[test]
fn restart_convergence_is_tolerant_and_converges_odd_inputs_inv_bot_1() {
    // INV-BOT-1: any input yields legal plans, never panics, and always converges.
    assert!(plan_restart_convergence(&PersistedState::default()).is_empty());

    let ids = Ids::new();
    let bot_id = ids.bot();
    let a = ids.thread();
    let b = ids.thread();
    let cyclic = PersistedState {
        bots: vec![BotRecord::new(bot_id.clone())],
        threads: vec![
            PersistedThreadState {
                bot_id: bot_id.clone(),
                thread_id: a.clone(),
                parent: Some(b.clone()),
                priority: 100,
                kind: ThreadKind::Subthread,
                status: LifecycleState::Deleted,
            },
            PersistedThreadState {
                bot_id: bot_id.clone(),
                thread_id: b.clone(),
                parent: Some(a.clone()),
                priority: 100,
                kind: ThreadKind::Subthread,
                status: LifecycleState::Active,
            },
            // Duplicate records are tolerated deterministically (first wins).
            PersistedThreadState {
                bot_id: bot_id.clone(),
                thread_id: b.clone(),
                parent: None,
                priority: 100,
                kind: ThreadKind::Root,
                status: LifecycleState::Deleted,
            },
        ],
    };
    let plans = plan_restart_convergence(&cyclic);
    let flattened: Vec<_> = plans.iter().flat_map(plan_pairs).collect();
    assert!(flattened.contains(&entry(&b, CascadeAction::Delete)));
    assert!(!flattened.iter().any(|(id, _)| id == a.as_str()));
    assert_eq!(plan_restart_convergence(&cyclic), plans);

    let mut converged = cyclic.clone();
    for thread in &mut converged.threads {
        if thread.thread_id == b {
            thread.status = LifecycleState::Deleted;
        }
    }
    assert!(plan_restart_convergence(&converged).is_empty());

    // Unknown bot/thread records and orphans do not panic or invent plans.
    let unrelated = PersistedState {
        bots: vec![BotRecord::new(ids.bot())],
        threads: vec![PersistedThreadState {
            bot_id: ids.bot(),
            thread_id: ids.thread(),
            parent: Some(ids.thread()),
            priority: 100,
            kind: ThreadKind::Subthread,
            status: LifecycleState::Active,
        }],
    };
    assert!(plan_restart_convergence(&unrelated).is_empty());
}

#[test]
fn bot_thread_host_port_accepts_ordered_close_requests_inv_bot_1() {
    // INV-BOT-1: close_thread is an infallible, idempotent convergence port.
    #[derive(Default)]
    struct RecordingHost {
        requests: Mutex<Vec<CloseRequest>>,
    }

    impl BotThreadHost for RecordingHost {
        fn close_thread(&self, request: CloseRequest) {
            self.requests.lock().unwrap().push(request);
        }
    }

    let ids = Ids::new();
    let bot_id: BotId = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    let root_id = ids.thread();
    let child_id = ids.thread();
    root(&mut directory, &bot_id, root_id.clone(), 100);
    subthread(&mut directory, &bot_id, child_id.clone(), &root_id, 100);

    let plan = directory.plan_delete(&root_id);
    let host: Arc<dyn BotThreadHost> = Arc::new(RecordingHost::default());
    for item in plan.iter() {
        let request = CloseRequest::from_entry(item).with_reason("delete");
        assert_eq!(request.thread_id, item.thread_id);
        assert_eq!(request.op, CloseOp::from(item.action));
        host.close_thread(request);
    }
    // Repeating the idempotent close plan is accepted with no error return.
    for item in plan.iter() {
        host.close_thread(CloseRequest::from_entry(item));
    }

    let recording = Arc::new(RecordingHost::default());
    for item in plan.iter() {
        recording.close_thread(CloseRequest::from_entry(item));
    }
    let requests = recording.requests.lock().unwrap();
    assert_eq!(requests.len(), plan.len());
    assert_eq!(requests[0].thread_id, root_id);
    assert_eq!(requests[0].op, CloseOp::Delete);
    assert_eq!(requests[1].thread_id, child_id);
    assert_eq!(requests[1].op, CloseOp::Delete);
    assert!(requests.iter().all(|request| request.reason.is_none()));
    assert_eq!(CascadeAction::Terminate.close_op(), CloseOp::Terminate);
    assert_eq!(CascadeAction::Delete.close_op(), CloseOp::Delete);
}
