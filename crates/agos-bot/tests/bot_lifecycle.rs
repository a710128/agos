//! Bot aggregate/lifecycle and deterministic ownership/cascade tests.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md

mod common;

use agos_bot::{BotError, BotThread, BotThreadHost};
use agos_domain::events::TombstoneCauseKindPayload;
use agos_domain::{Bot, BotStatus, EventKind, Thread as DomainThread, ThreadStatus};
use agos_thread::CloseOperation;
use common::{Harness, bot_id, lock, thread_id, ts};
use serde_json::json;

#[test]
fn inv_thread_6_9_bot_priority_entity_and_snapshot_default_and_extremes() {
    // INV-THREAD-6, INV-THREAD-9: Bot aggregate keeps entity identity, 0..=255
    // priority (default 128), active/deleted status, and sorted owned Threads.
    let harness = Harness::new();
    let created_at = ts(42);
    let default_bot = harness
        .manager
        .create_bot(bot_id(1), Some("default".to_owned()), None, created_at)
        .expect("create default bot");
    assert_eq!(default_bot.priority(), 128);
    assert_eq!(default_bot.name(), Some("default"));
    assert_eq!(default_bot.status(), BotStatus::Active);
    assert_eq!(default_bot.created_at(), created_at);

    let min_bot = harness
        .manager
        .create_bot(bot_id(2), None, Some(0), created_at)
        .expect("create min bot");
    let max_bot = harness
        .manager
        .create_bot(bot_id(3), Some("max".to_owned()), Some(255), created_at)
        .expect("create max bot");
    assert_eq!(min_bot.priority(), 0);
    assert_eq!(max_bot.priority(), 255);
    assert_eq!(harness.host.registered_bots().len(), 3);

    let root = harness.add_thread(
        thread_id(2),
        default_bot.id().clone(),
        None,
        ThreadStatus::Active,
    );
    let child = harness.add_thread(
        thread_id(1),
        default_bot.id().clone(),
        Some(root.entity().expect("root").id().clone()),
        ThreadStatus::Active,
    );
    let snapshot = harness
        .manager
        .bot_snapshot(default_bot.id())
        .expect("bot snapshot");
    assert_eq!(
        snapshot.bot,
        harness.manager.get_bot(default_bot.id()).expect("bot")
    );
    assert_eq!(
        snapshot.owned_thread_ids,
        vec![thread_id(1), thread_id(2)],
        "owned Thread ids are snapshot in ascending order"
    );
    assert_eq!(
        harness
            .manager
            .get_bot(default_bot.id())
            .expect("bot")
            .status(),
        BotStatus::Active
    );
    assert_eq!(
        harness.manager.children(root.entity().expect("root").id()),
        vec![child.entity().expect("child").id().clone()]
    );

    let events = harness.observer.events();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].kind(), EventKind::BotCreated);
    assert_eq!(events[0].bot_id, default_bot.id().clone());
    assert_eq!(events[0].created_at, created_at);
    assert_eq!(
        events[0].payload_json(),
        json!({"name": "default", "priority": 128})
    );
    let log = lock(&harness.log).clone();
    assert_eq!(
        &log[0..2],
        &[
            "event:bot.created".to_owned(),
            format!("host:register_bot:{}", default_bot.id()),
        ]
    );
}

#[test]
fn inv_thread_6_9_persist_5_bot_delete_cascades_forest_preorder_and_is_idempotent() {
    // INV-THREAD-6, INV-THREAD-9, INV-PERSIST-5: bot.delete observes bot.deleted
    // first, then closes every Thread in deterministic forest pre-order (roots
    // and siblings ascending by thread_id); repeats/non-existent are empty.
    let harness = Harness::new();
    let bot = harness
        .manager
        .create_bot(bot_id(1), Some("assistant".to_owned()), None, ts(10))
        .expect("create bot");
    let root_a = thread_id(1);
    let root_b = thread_id(2);
    let child_b = thread_id(3);
    let child_a1 = thread_id(4);
    let child_a2 = thread_id(5);
    let grandchild = thread_id(6);

    // Register in non-sorted order so ordering is proven deterministic.
    let t_root_b = harness.add_thread(root_b.clone(), bot.id().clone(), None, ThreadStatus::Active);
    let t_grandchild = harness.add_thread(
        grandchild.clone(),
        bot.id().clone(),
        Some(child_a1.clone()),
        ThreadStatus::Active,
    );
    let t_child_a1 = harness.add_thread(
        child_a1.clone(),
        bot.id().clone(),
        Some(root_a.clone()),
        ThreadStatus::Active,
    );
    let t_child_a2 = harness.add_thread(
        child_a2.clone(),
        bot.id().clone(),
        Some(root_a.clone()),
        ThreadStatus::Active,
    );
    let t_child_b = harness.add_thread(
        child_b.clone(),
        bot.id().clone(),
        Some(root_b.clone()),
        ThreadStatus::Active,
    );
    let t_root_a = harness.add_thread(root_a.clone(), bot.id().clone(), None, ThreadStatus::Active);

    let expected_forest = vec![
        root_a.clone(),
        child_a1.clone(),
        grandchild.clone(),
        child_a2.clone(),
        root_b.clone(),
        child_b.clone(),
    ];
    assert_eq!(
        harness.manager.bot_forest_preorder(bot.id()),
        expected_forest
    );
    assert_eq!(
        harness.manager.subtree_preorder(&root_a),
        vec![
            root_a.clone(),
            child_a1.clone(),
            grandchild.clone(),
            child_a2.clone(),
        ]
    );
    assert_eq!(
        harness.manager.children(&root_a),
        vec![child_a1.clone(), child_a2.clone()]
    );
    let histories_before: Vec<Vec<String>> = [
        &t_root_a,
        &t_child_a1,
        &t_grandchild,
        &t_child_a2,
        &t_root_b,
        &t_child_b,
    ]
    .iter()
    .map(|thread| thread.history())
    .collect();

    let deleted = harness.manager.delete_bot(bot.id(), ts(20));
    assert_eq!(deleted.affected_thread_ids, expected_forest);
    assert_eq!(
        harness.manager.get_bot(bot.id()).expect("bot").status(),
        BotStatus::Deleted
    );
    for thread in [
        &t_root_a,
        &t_child_a1,
        &t_grandchild,
        &t_child_a2,
        &t_root_b,
        &t_child_b,
    ] {
        assert_eq!(thread.status(), ThreadStatus::Deleted);
        let closes = thread.closes();
        assert_eq!(closes.len(), 1);
        assert_eq!(closes[0].operation, CloseOperation::Delete);
        assert_eq!(closes[0].cause.kind, TombstoneCauseKindPayload::BotDelete);
        assert_eq!(closes[0].cause.bot_id, Some(bot.id().to_string()));
        assert_eq!(closes[0].cause.root_thread_id, None);
        assert_eq!(closes[0].reason, None);
    }
    let histories_after: Vec<Vec<String>> = [
        &t_root_a,
        &t_child_a1,
        &t_grandchild,
        &t_child_a2,
        &t_root_b,
        &t_child_b,
    ]
    .iter()
    .map(|thread| thread.history())
    .collect();
    assert_eq!(
        histories_after, histories_before,
        "tombstoned Thread history stays read-only"
    );

    let events = harness.observer.events();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].kind(), EventKind::BotDeleted);
    assert_eq!(events[1].bot_id, bot.id().clone());
    assert_eq!(events[1].created_at, ts(20));
    assert_eq!(events[1].payload_json(), json!({"reason": null}));

    let log = lock(&harness.log).clone();
    let event_pos = log
        .iter()
        .position(|entry| entry == "event:bot.deleted")
        .expect("bot.deleted observed");
    let close_positions: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.starts_with("close:"))
        .map(|(index, _)| index)
        .collect();
    assert_eq!(close_positions.len(), 6);
    assert!(close_positions.iter().all(|pos| *pos > event_pos));
    let closed_entries: Vec<&String> = close_positions.iter().map(|pos| &log[*pos]).collect();
    let expected_close_entries: Vec<String> = expected_forest
        .iter()
        .map(|thread_id| format!("close:{thread_id}:Delete:bot_delete"))
        .collect();
    assert_eq!(
        closed_entries,
        expected_close_entries.iter().collect::<Vec<_>>()
    );
    let unregister_pos = log
        .iter()
        .position(|entry| entry == &format!("host:unregister_bot:{}", bot.id()))
        .expect("host unregister callback");
    assert!(close_positions.iter().all(|pos| *pos < unregister_pos));
    assert_eq!(
        harness.host.closed_batches(),
        vec![
            vec![
                root_a.clone(),
                child_a1.clone(),
                grandchild.clone(),
                child_a2.clone(),
            ],
            vec![root_b.clone(), child_b.clone()],
        ]
    );

    // Deleted Bot rejects new ownership/work and memory namespace access.
    assert_eq!(
        harness.manager.require_active(bot.id()),
        Err(BotError::Deleted(bot.id().clone()))
    );
    assert!(!harness.manager.memory_namespace_accessible(bot.id()));
    assert!(!harness.manager.memory_namespace_accessible(&bot_id(99)));

    // Repeated delete/missing delete are idempotent empty lists with no events.
    let close_count_before: usize = [
        &t_root_a,
        &t_child_a1,
        &t_grandchild,
        &t_child_a2,
        &t_root_b,
        &t_child_b,
    ]
    .iter()
    .map(|thread| thread.closes().len())
    .sum();
    assert_eq!(
        harness.manager.delete_bot(bot.id(), ts(30)),
        Default::default()
    );
    assert_eq!(
        harness.manager.delete_bot(&bot_id(99), ts(30)),
        Default::default()
    );
    assert_eq!(harness.observer.events().len(), 2);
    assert_eq!(harness.host.unregistered_bots(), vec![bot.id().clone()]);
    let close_count_after: usize = [
        &t_root_a,
        &t_child_a1,
        &t_grandchild,
        &t_child_a2,
        &t_root_b,
        &t_child_b,
    ]
    .iter()
    .map(|thread| thread.closes().len())
    .sum();
    assert_eq!(close_count_after, close_count_before);
}

#[test]
fn inv_thread_6_9_terminate_delete_subtree_idempotent_upgrade_and_missing() {
    // INV-THREAD-6, INV-THREAD-9: terminate/delete cascade through the subtree
    // pre-order, are idempotent on repeats/missing nodes, and terminated
    // Threads upgrade to deleted without downgrade.
    let harness = Harness::new();
    let bot = harness
        .manager
        .create_bot(bot_id(1), None, Some(64), ts(1))
        .expect("create bot");
    let root = thread_id(1);
    let child = thread_id(2);
    let sibling = thread_id(3);
    let t_root = harness.add_thread(root.clone(), bot.id().clone(), None, ThreadStatus::Active);
    let t_child = harness.add_thread(
        child.clone(),
        bot.id().clone(),
        Some(root.clone()),
        ThreadStatus::Active,
    );
    let t_sibling = harness.add_thread(
        sibling.clone(),
        bot.id().clone(),
        None,
        ThreadStatus::Active,
    );

    assert_eq!(
        harness.manager.terminate_thread(&thread_id(99)),
        Default::default()
    );
    let terminated = harness.manager.terminate_thread(&root);
    assert_eq!(
        terminated.affected_thread_ids,
        vec![root.clone(), child.clone()]
    );
    assert_eq!(t_root.status(), ThreadStatus::Terminated);
    assert_eq!(t_child.status(), ThreadStatus::Terminated);
    assert_eq!(t_sibling.status(), ThreadStatus::Active);
    assert_eq!(t_root.closes()[0].operation, CloseOperation::Terminate);
    assert_eq!(
        t_root.closes()[0].cause.kind,
        TombstoneCauseKindPayload::ThreadTerminate
    );
    assert_eq!(
        t_root.closes()[0].cause.root_thread_id,
        Some(root.to_string())
    );

    let closes_before = t_root.closes().len() + t_child.closes().len();
    assert_eq!(harness.manager.terminate_thread(&root), Default::default());
    assert_eq!(
        t_root.closes().len() + t_child.closes().len(),
        closes_before
    );

    let upgraded = harness.manager.delete_thread(&root);
    assert_eq!(
        upgraded.affected_thread_ids,
        vec![root.clone(), child.clone()]
    );
    assert_eq!(t_root.status(), ThreadStatus::Deleted);
    assert_eq!(t_child.status(), ThreadStatus::Deleted);
    assert_eq!(t_sibling.status(), ThreadStatus::Active);
    assert_eq!(
        t_root.closes().last().expect("upgrade close").operation,
        CloseOperation::Delete
    );
    assert_eq!(
        t_child.closes().last().expect("upgrade close").cause.kind,
        TombstoneCauseKindPayload::ThreadDelete
    );

    let total_before = t_root.closes().len() + t_child.closes().len();
    assert_eq!(harness.manager.delete_thread(&root), Default::default());
    assert_eq!(harness.manager.terminate_thread(&root), Default::default());
    assert_eq!(
        harness.manager.delete_thread(&thread_id(99)),
        Default::default()
    );
    assert_eq!(t_root.closes().len() + t_child.closes().len(), total_before);
    assert_eq!(harness.host.closed_batches().len(), 2);
    assert_eq!(
        harness.host.closed_batches()[0],
        vec![root.clone(), child.clone()]
    );
}

#[test]
fn inv_thread_6_9_persist_5_restart_rebuilds_ownership_and_converges_tombstones() {
    // INV-THREAD-6, INV-THREAD-9, INV-PERSIST-5: persisted Bot/Thread records
    // rebuild aggregate ownership; active descendants under persisted tombstones
    // are planned in deterministic forest pre-order with the owning cause and
    // converge before normal recovery without touching healthy Threads.
    let harness = Harness::new();
    let active_bot = Bot::with_priority(bot_id(1), Some("active".to_owned()), 100, ts(1));
    let deleted_bot = Bot::from_parts(
        bot_id(2),
        Some("deleted".to_owned()),
        200,
        BotStatus::Deleted,
        ts(1),
    );

    let t1 = thread_id(20);
    let t2 = thread_id(21);
    let t3 = thread_id(22);
    let t4 = thread_id(23);
    let t5 = thread_id(24);
    let t6 = thread_id(25);
    let t7 = thread_id(26);
    let t8 = thread_id(27);

    let entities = vec![
        DomainThread::from_parts(
            t1.clone(),
            active_bot.id().clone(),
            None,
            None,
            100,
            ThreadStatus::Terminated,
            ts(1),
        ),
        DomainThread::from_parts(
            t2.clone(),
            active_bot.id().clone(),
            None,
            Some(t1.clone()),
            110,
            ThreadStatus::Active,
            ts(1),
        ),
        DomainThread::from_parts(
            t3.clone(),
            active_bot.id().clone(),
            None,
            Some(t2.clone()),
            120,
            ThreadStatus::Active,
            ts(1),
        ),
        DomainThread::from_parts(
            t4.clone(),
            active_bot.id().clone(),
            None,
            None,
            100,
            ThreadStatus::Deleted,
            ts(1),
        ),
        DomainThread::from_parts(
            t5.clone(),
            active_bot.id().clone(),
            None,
            Some(t4.clone()),
            110,
            ThreadStatus::Active,
            ts(1),
        ),
        DomainThread::from_parts(
            t6.clone(),
            active_bot.id().clone(),
            None,
            None,
            100,
            ThreadStatus::Active,
            ts(1),
        ),
        DomainThread::from_parts(
            t7.clone(),
            deleted_bot.id().clone(),
            None,
            None,
            200,
            ThreadStatus::Active,
            ts(1),
        ),
        DomainThread::from_parts(
            t8.clone(),
            deleted_bot.id().clone(),
            None,
            Some(t7.clone()),
            210,
            ThreadStatus::Active,
            ts(1),
        ),
    ];
    for entity in &entities {
        harness.add_restored_host_thread(entity.clone());
    }

    // Restore with persisted records; ownership/tree queries must be rebuilt.
    harness
        .manager
        .restore_from_records(&[active_bot.clone(), deleted_bot.clone()], &entities);
    assert_eq!(
        harness.manager.owned_thread_ids(active_bot.id()),
        vec![
            t1.clone(),
            t2.clone(),
            t3.clone(),
            t4.clone(),
            t5.clone(),
            t6.clone()
        ]
    );
    assert_eq!(
        harness.manager.owned_thread_ids(deleted_bot.id()),
        vec![t7.clone(), t8.clone()]
    );
    assert_eq!(
        harness
            .manager
            .thread_ownership(&t3)
            .expect("ownership")
            .parent_thread_id,
        Some(t2.clone())
    );
    assert_eq!(harness.manager.children(&t1), vec![t2.clone()]);
    assert_eq!(
        harness.manager.subtree_preorder(&t1),
        vec![t1.clone(), t2.clone(), t3.clone()]
    );
    assert_eq!(
        harness.manager.bot_forest_preorder(active_bot.id()),
        vec![
            t1.clone(),
            t2.clone(),
            t3.clone(),
            t4.clone(),
            t5.clone(),
            t6.clone()
        ]
    );
    assert!(harness.manager.memory_namespace_accessible(active_bot.id()));
    assert!(
        !harness
            .manager
            .memory_namespace_accessible(deleted_bot.id())
    );

    // Parent-first restore ordering puts every parent before its children.
    let shuffled = vec![
        entities[2].clone(),
        entities[5].clone(),
        entities[7].clone(),
        entities[1].clone(),
        entities[4].clone(),
        entities[6].clone(),
        entities[3].clone(),
        entities[0].clone(),
    ];
    let ordered = agos_bot::order_threads_parent_first(&shuffled);
    let position = |target: &agos_domain::ThreadId| {
        ordered
            .iter()
            .position(|thread| thread.id() == target)
            .expect("thread ordered")
    };
    assert!(position(&t1) < position(&t2));
    assert!(position(&t2) < position(&t3));
    assert!(position(&t4) < position(&t5));
    assert!(position(&t7) < position(&t8));
    assert_eq!(ordered.len(), entities.len());

    let plan = harness.manager.tombstone_convergence_plan();
    let planned_ids: Vec<agos_domain::ThreadId> =
        plan.iter().map(|step| step.thread_id.clone()).collect();
    assert_eq!(
        planned_ids,
        vec![t2.clone(), t3.clone(), t5.clone(), t7.clone(), t8.clone()]
    );
    let step_for = |target: &agos_domain::ThreadId| {
        plan.iter()
            .find(|step| &step.thread_id == target)
            .expect("planned step")
    };
    for target in [&t2, &t3] {
        let step = step_for(target);
        assert_eq!(step.operation, CloseOperation::Terminate);
        assert_eq!(step.cause.kind, TombstoneCauseKindPayload::ThreadTerminate);
        assert_eq!(step.cause.root_thread_id, Some(t1.to_string()));
    }
    let t5_step = step_for(&t5);
    assert_eq!(t5_step.operation, CloseOperation::Delete);
    assert_eq!(t5_step.cause.kind, TombstoneCauseKindPayload::ThreadDelete);
    assert_eq!(t5_step.cause.root_thread_id, Some(t4.to_string()));
    for target in [&t7, &t8] {
        let step = step_for(target);
        assert_eq!(step.operation, CloseOperation::Delete);
        assert_eq!(step.cause.kind, TombstoneCauseKindPayload::BotDelete);
        assert_eq!(step.cause.bot_id, Some(deleted_bot.id().to_string()));
        assert_eq!(step.cause.root_thread_id, None);
    }

    let converged = harness.manager.converge_tombstone_descendants();
    assert_eq!(
        converged.planned_thread_ids,
        vec![t2.clone(), t3.clone(), t5.clone(), t7.clone(), t8.clone()]
    );
    assert_eq!(
        converged.affected_thread_ids,
        vec![t2.clone(), t3.clone(), t5.clone(), t7.clone(), t8.clone()]
    );
    let status = |target: &agos_domain::ThreadId| {
        harness
            .manager
            .thread_ownership(target)
            .expect("ownership")
            .status
    };
    assert_eq!(status(&t2), ThreadStatus::Terminated);
    assert_eq!(status(&t3), ThreadStatus::Terminated);
    assert_eq!(status(&t5), ThreadStatus::Deleted);
    assert_eq!(status(&t7), ThreadStatus::Deleted);
    assert_eq!(status(&t8), ThreadStatus::Deleted);
    assert_eq!(status(&t6), ThreadStatus::Active);
    assert_eq!(
        harness.host.thread(&t6).expect("normal thread").status(),
        ThreadStatus::Active
    );
    assert!(
        harness
            .host
            .fake_thread(&t6)
            .expect("normal thread")
            .closes()
            .is_empty()
    );

    // Convergence is idempotent on retry/restart.
    assert!(harness.manager.tombstone_convergence_plan().is_empty());
    let second = harness.manager.converge_tombstone_descendants();
    assert!(second.planned_thread_ids.is_empty());
    assert!(second.affected_thread_ids.is_empty());
}

#[test]
fn inv_repo_9_bot_lifecycle_registration_failure_surfaces_without_directory_entry() {
    // INV-REPO-9: Bot lifecycle works only through injected ports; a host
    // registration rejection is surfaced without local owned state.
    struct RejectingHost;
    impl agos_bot::BotThreadHost for RejectingHost {
        fn thread(
            &self,
            _thread_id: &agos_domain::ThreadId,
        ) -> Option<std::sync::Arc<dyn agos_bot::BotThread>> {
            None
        }
        fn register_bot(&self, _bot: &Bot) -> Result<(), agos_bot::BotHostError> {
            Err(agos_bot::BotHostError::AlreadyExists(
                "duplicate".to_owned(),
            ))
        }
    }
    let manager = agos_bot::BotManager::new(
        std::sync::Arc::new(RejectingHost),
        std::sync::Arc::new(agos_bot::NoopBotLifecycleObserver),
    );
    let id = bot_id(7);
    assert_eq!(
        manager.create_bot(id.clone(), None, None, ts(1)),
        Err(BotError::Host(agos_bot::BotHostError::AlreadyExists(
            "duplicate".to_owned()
        )))
    );
    assert!(manager.get_bot(&id).is_none());
}
