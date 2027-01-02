//! Bot aggregate, BotDirectory ownership, restore, and ephemeral removal tests.
//!
//! Invariants: INV-BOT-2, INV-BOT-3.

mod support;

use agos_bot::{
    Bot, BotDirectory, BotRecord, BotStatus, DEFAULT_BOT_PRIORITY, DirectoryError, PersistedState,
    PersistedThreadState, ThreadKind, ThreadMeta, bot_created_batch, bot_deleted_batch,
};
use agos_domain::{
    BotCreatedPayload, BotDeletedPayload, EventKind, EventPayload, TaskTag, Timestamp,
};
use agos_thread::{Durability, LifecycleState, Ownership};
use support::{Ids, register_active_bot, root, subthread};

#[test]
fn bot_aggregate_lifecycle_and_events() {
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut bot = Bot::new(bot_id.clone());
    assert_eq!(bot.priority(), DEFAULT_BOT_PRIORITY);
    assert_eq!(bot.priority(), 128);
    assert_eq!(bot.status(), BotStatus::Active);
    assert_eq!(bot.record().priority, 128);

    let now = Timestamp::from_unix_millis(1_700_000_000_123);
    let created = bot.created_batch(now).expect("created batch");
    assert_eq!(created.bot_id, bot_id);
    assert_eq!(created.events.len(), 1);
    assert_eq!(created.events[0].kind, EventKind::BotCreated);
    assert!(created.events[0].thread_id.is_none());
    assert_eq!(
        created.events[0].payload,
        EventPayload::BotCreated(BotCreatedPayload {
            name: None,
            priority: 128,
            plugins: Vec::new(),
        })
    );
    created.validate().expect("valid created batch");

    assert!(bot.delete());
    assert_eq!(bot.status(), BotStatus::Deleted);
    assert!(!bot.delete(), "repeated delete is an idempotent no-op");
    assert_eq!(bot.status(), BotStatus::Deleted);
    assert_eq!(bot.record().status, BotStatus::Deleted);

    let deleted = bot
        .deleted_batch(now, Some("user_request".to_owned()))
        .expect("deleted batch");
    assert_eq!(deleted.events[0].kind, EventKind::BotDeleted);
    assert_eq!(
        deleted.events[0].payload,
        EventPayload::BotDeleted(BotDeletedPayload {
            reason: Some("user_request".to_owned()),
        })
    );

    let profile = Bot::with_profile(ids.bot(), Some("alpha".to_owned()), 7);
    assert_eq!(profile.name(), Some("alpha"));
    assert_eq!(profile.priority(), 7);
    let rehydrated = Bot::from_record(profile.record());
    assert_eq!(rehydrated, profile);
    assert_eq!(
        bot_created_batch(profile.bot_id().clone(), Some("alpha".to_owned()), 7, now)
            .expect("free created batch"),
        profile.created_batch(now).expect("method created batch")
    );
    assert_eq!(
        bot_deleted_batch(bot_id.clone(), None, now).expect("free deleted batch"),
        Bot::from_record(BotRecord::new(bot_id))
            .deleted_batch(now, None)
            .expect("method deleted batch")
    );
}

#[test]
fn directory_registration_and_queries_inv_bot_2() {
    // INV-BOT-2: BotDirectory is the sole ownership authority and enforces
    // same-bot parent chains, priority bounds, and deterministic queries.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let other_bot = ids.bot();
    let mut directory = BotDirectory::new();

    assert!(
        directory
            .register_bot(BotRecord::new(bot_id.clone()))
            .unwrap()
    );
    assert!(
        !directory
            .register_bot(BotRecord::new(bot_id.clone()))
            .unwrap()
    );
    let mut conflicting = BotRecord::new(bot_id.clone());
    conflicting.priority = 9;
    assert_eq!(
        directory.register_bot(conflicting),
        Err(DirectoryError::DuplicateBot(bot_id.clone()))
    );
    register_active_bot(&mut directory, other_bot.clone());

    let root_a = ids.thread();
    let root_b = ids.thread();
    let child_a = ids.thread();
    let child_b = ids.thread();
    let grandchild = ids.thread();

    root(&mut directory, &bot_id, root_a.clone(), 100);
    root(&mut directory, &bot_id, root_b.clone(), 120);
    let duplicate = ThreadMeta::root(bot_id.clone(), root_a.clone(), 100);
    assert!(!directory.register_thread(duplicate).unwrap());
    let conflicting_root = ThreadMeta::root(bot_id.clone(), root_a.clone(), 101);
    assert_eq!(
        directory.register_thread(conflicting_root),
        Err(DirectoryError::DuplicateThread(root_a.clone()))
    );

    // Parent must exist and belong to the same bot.
    let orphan = ids.thread();
    assert_eq!(
        directory.register_thread(ThreadMeta::subthread(
            bot_id.clone(),
            orphan.clone(),
            child_a.clone(),
            100,
        )),
        Err(DirectoryError::ParentMissing(orphan.clone()))
    );
    assert_eq!(
        directory.register_thread(ThreadMeta::root(other_bot.clone(), ids.thread(), 128)),
        Ok(true)
    );
    let other_root = directory.roots(&other_bot)[0].clone();
    let cross_child = ids.thread();
    assert_eq!(
        directory.register_thread(ThreadMeta::subthread(
            bot_id.clone(),
            cross_child.clone(),
            other_root.clone(),
            128,
        )),
        Err(DirectoryError::CrossBotParent {
            child: cross_child,
            parent: other_root,
        })
    );

    // Kind/parent consistency.
    let bad_root = ids.thread();
    let mut with_parent = ThreadMeta::root(bot_id.clone(), bad_root.clone(), 100);
    with_parent.parent = Some(root_a.clone());
    assert_eq!(
        directory.register_thread(with_parent),
        Err(DirectoryError::InvalidParentForKind(bad_root))
    );
    let bad_sub = ids.thread();
    let mut sub_without_parent =
        ThreadMeta::subthread(bot_id.clone(), bad_sub.clone(), root_a.clone(), 100);
    sub_without_parent.parent = None;
    assert_eq!(
        directory.register_thread(sub_without_parent),
        Err(DirectoryError::InvalidParentForKind(bad_sub))
    );

    // Child priority must be numerically >= source base (never outrank source).
    let bad_priority = ids.thread();
    assert_eq!(
        directory.register_thread(ThreadMeta::subthread(
            bot_id.clone(),
            bad_priority.clone(),
            root_a.clone(),
            99,
        )),
        Err(DirectoryError::PriorityViolation {
            child: bad_priority,
            parent: root_a.clone(),
        })
    );
    subthread(&mut directory, &bot_id, child_a.clone(), &root_a, 100);
    subthread(&mut directory, &bot_id, child_b.clone(), &root_a, 150);
    subthread(&mut directory, &bot_id, grandchild.clone(), &child_a, 100);

    // Register in reverse order to verify sorting is by thread id string.
    let roots = directory.roots(&bot_id);
    let mut expected_roots = vec![root_a.clone(), root_b.clone()];
    expected_roots.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    assert_eq!(roots, expected_roots);

    let children = directory.children(&root_a);
    let mut expected_children = vec![child_a.clone(), child_b.clone()];
    expected_children.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    assert_eq!(children, expected_children);

    let all = directory.bot_threads(&bot_id);
    let mut expected_all = vec![
        root_a.clone(),
        root_b.clone(),
        child_a.clone(),
        child_b.clone(),
        grandchild.clone(),
    ];
    expected_all.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    assert_eq!(all, expected_all);

    assert_eq!(
        directory.ancestors(&grandchild),
        vec![child_a.clone(), root_a.clone()]
    );
    assert!(directory.is_ancestor(&root_a, &grandchild));
    assert!(!directory.is_ancestor(&grandchild, &root_a));
    assert_eq!(
        directory.subtree(&root_a),
        vec![
            root_a.clone(),
            child_a.clone(),
            grandchild.clone(),
            child_b.clone()
        ]
    );
    assert_eq!(
        directory.ownership(&root_a),
        Some(Ownership::BotRootDetached)
    );
    assert_eq!(
        directory.ownership(&child_a),
        Some(Ownership::SourceSubthread)
    );
    assert_eq!(directory.thread(&root_a).unwrap().priority, 100);
}

#[test]
fn directory_rejects_deleted_bot_resurrection_and_status_is_monotonic() {
    // INV-BOT-2: status transitions are monotonic and never downgrade.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    let node = ids.thread();
    root(&mut directory, &bot_id, node.clone(), 128);

    assert!(directory.set_thread_status(&node, LifecycleState::Terminated));
    assert!(!directory.set_thread_status(&node, LifecycleState::Terminated));
    assert!(!directory.set_thread_status(&node, LifecycleState::Active));
    assert!(!directory.set_thread_status(&node, LifecycleState::Terminated));
    assert!(directory.set_thread_status(&node, LifecycleState::Deleted));
    assert!(!directory.set_thread_status(&node, LifecycleState::Terminated));
    assert!(!directory.set_thread_status(&node, LifecycleState::Active));
    assert_eq!(
        directory.thread(&node).unwrap().status,
        LifecycleState::Deleted
    );
    assert!(!directory.set_thread_status(&ids.thread(), LifecycleState::Deleted));

    assert!(directory.mark_bot_deleted(&bot_id));
    assert!(!directory.mark_bot_deleted(&bot_id));
    assert!(!directory.mark_bot_deleted(&ids.bot()));
    assert!(directory.bot(&bot_id).unwrap().is_deleted());
    assert_eq!(
        directory.register_bot(BotRecord::new(bot_id.clone())),
        Err(DirectoryError::BotDeleted(bot_id))
    );
}

#[test]
fn directory_restore_from_records_validates_forest() {
    // INV-BOT-2: restore rebuilds the same authoritative forest from pure records.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let other_bot = ids.bot();
    let root_id = ids.thread();
    let child_id = ids.thread();
    let grandchild_id = ids.thread();
    let detached_id = ids.thread();

    let mut records = vec![
        PersistedThreadState {
            bot_id: bot_id.clone(),
            thread_id: grandchild_id.clone(),
            parent: Some(child_id.clone()),
            priority: 110,
            kind: ThreadKind::Subthread,
            status: LifecycleState::Active,
        },
        PersistedThreadState {
            bot_id: bot_id.clone(),
            thread_id: child_id.clone(),
            parent: Some(root_id.clone()),
            priority: 100,
            kind: ThreadKind::Subthread,
            status: LifecycleState::Active,
        },
        PersistedThreadState {
            bot_id: bot_id.clone(),
            thread_id: detached_id.clone(),
            parent: None,
            priority: 200,
            kind: ThreadKind::Task {
                tag: Some(TaskTag::new("collector")),
                durability: Durability::Ephemeral,
            },
            status: LifecycleState::Active,
        },
        PersistedThreadState {
            bot_id: bot_id.clone(),
            thread_id: root_id.clone(),
            parent: None,
            priority: 90,
            kind: ThreadKind::Root,
            status: LifecycleState::Terminated,
        },
    ];
    records.push(records[0].clone());
    let state = PersistedState {
        bots: vec![
            BotRecord::new(bot_id.clone()),
            BotRecord::new(other_bot.clone()),
        ],
        threads: records,
    };
    let directory = BotDirectory::from_records(&state).expect("restore");
    assert_eq!(
        directory.ancestors(&grandchild_id),
        vec![child_id.clone(), root_id.clone()]
    );
    assert_eq!(
        directory.ownership(&detached_id),
        Some(Ownership::BotRootDetached)
    );
    assert!(directory.is_ephemeral(&detached_id));
    assert_eq!(
        directory.thread(&root_id).unwrap().status,
        LifecycleState::Terminated
    );
    assert_eq!(
        BotDirectory::restore_from_records(&state)
            .unwrap()
            .bot_threads(&bot_id),
        directory.bot_threads(&bot_id)
    );

    // Missing parent is rejected.
    let missing_parent_child = ids.thread();
    let mut missing = state.clone();
    missing.threads.push(PersistedThreadState {
        bot_id: bot_id.clone(),
        thread_id: missing_parent_child.clone(),
        parent: Some(ids.thread()),
        priority: 128,
        kind: ThreadKind::Subthread,
        status: LifecycleState::Active,
    });
    assert_eq!(
        BotDirectory::from_records(&missing).unwrap_err(),
        DirectoryError::ParentMissing(missing_parent_child)
    );

    // Cross-bot parent is rejected.
    let cross_child = ids.thread();
    let mut cross = PersistedState {
        bots: state.bots.clone(),
        threads: vec![
            PersistedThreadState {
                bot_id: bot_id.clone(),
                thread_id: root_id.clone(),
                parent: None,
                priority: 100,
                kind: ThreadKind::Root,
                status: LifecycleState::Active,
            },
            PersistedThreadState {
                bot_id: other_bot.clone(),
                thread_id: ids.thread(),
                parent: None,
                priority: 100,
                kind: ThreadKind::Root,
                status: LifecycleState::Active,
            },
        ],
    };
    let other_root = cross.threads[1].thread_id.clone();
    cross.threads.push(PersistedThreadState {
        bot_id: bot_id.clone(),
        thread_id: cross_child.clone(),
        parent: Some(other_root.clone()),
        priority: 100,
        kind: ThreadKind::Subthread,
        status: LifecycleState::Active,
    });
    assert_eq!(
        BotDirectory::from_records(&cross).unwrap_err(),
        DirectoryError::CrossBotParent {
            child: cross_child,
            parent: other_root,
        }
    );

    // Parent cycle is rejected.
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
                status: LifecycleState::Active,
            },
            PersistedThreadState {
                bot_id: bot_id.clone(),
                thread_id: b.clone(),
                parent: Some(a.clone()),
                priority: 100,
                kind: ThreadKind::Subthread,
                status: LifecycleState::Active,
            },
        ],
    };
    assert!(matches!(
        BotDirectory::from_records(&cyclic),
        Err(DirectoryError::ParentCycle(_))
    ));
}

#[test]
fn ephemeral_remove_is_o1_tombstone_free_and_idempotent_inv_bot_3() {
    // INV-BOT-3: ephemeral removal is O(1), leaves no tombstone, and is idempotent.
    let ids = Ids::new();
    let bot_id = ids.bot();
    let mut directory = BotDirectory::new();
    register_active_bot(&mut directory, bot_id.clone());
    let root_id = ids.thread();
    root(&mut directory, &bot_id, root_id.clone(), 100);

    let ephemeral_ids: Vec<_> = (0..200).map(|_| ids.thread()).collect();
    for id in &ephemeral_ids {
        directory
            .register_thread(ThreadMeta::task(
                bot_id.clone(),
                id.clone(),
                Some(root_id.clone()),
                200,
                Some(TaskTag::new("recall")),
                Durability::Ephemeral,
            ))
            .unwrap();
    }
    let durable_child = ids.thread();
    let durable_task = ids.thread();
    subthread(
        &mut directory,
        &bot_id,
        durable_child.clone(),
        &root_id,
        100,
    );
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            durable_task.clone(),
            Some(root_id.clone()),
            128,
            None,
            Durability::Durable,
        ))
        .unwrap();

    let target = &ephemeral_ids[100];
    let before = directory.bot_threads(&bot_id).len();
    assert!(directory.remove_thread(target));
    assert!(
        !directory.remove_thread(target),
        "repeated remove is idempotent"
    );
    assert_eq!(directory.bot_threads(&bot_id).len(), before - 1);
    assert!(
        directory.thread(target).is_none(),
        "no tombstone node remains"
    );
    assert!(!directory.contains_thread(target));
    assert!(!directory.children(&root_id).contains(target));
    assert!(!directory.subtree(&root_id).contains(target));

    // No persistence/tombstone artifact appears in plans.
    let delete_plan = directory.plan_delete(&root_id);
    assert!(!delete_plan.contains(target));
    let bot_plan = directory.plan_delete_bot(&bot_id);
    assert!(
        !bot_plan
            .thread_entries()
            .any(|entry| entry.thread_id == *target)
    );

    // Other ephemeral siblings stay intact.
    for (idx, id) in ephemeral_ids.iter().enumerate() {
        if idx != 100 {
            assert!(directory.contains_thread(id));
        }
    }
    // Durable nodes are never removable through the ephemeral path.
    assert!(!directory.remove_thread(&durable_child));
    assert!(!directory.remove_thread(&durable_task));
    assert!(directory.contains_thread(&durable_child));
    assert!(directory.contains_thread(&durable_task));

    // Ephemeral node with a child refuses removal without mutation.
    let parent = ids.thread();
    let nested = ids.thread();
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            parent.clone(),
            None,
            128,
            None,
            Durability::Ephemeral,
        ))
        .unwrap();
    directory
        .register_thread(ThreadMeta::task(
            bot_id.clone(),
            nested.clone(),
            Some(parent.clone()),
            128,
            None,
            Durability::Ephemeral,
        ))
        .unwrap();
    assert!(!directory.remove_thread(&parent));
    assert!(directory.contains_thread(&parent));
    assert!(directory.remove_thread(&nested));
    assert!(directory.remove_thread(&parent));
}
