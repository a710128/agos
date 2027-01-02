#![allow(missing_docs)]
mod support;

use agos_domain::{BotId, Delivery, GateId, HistoryQuery, IdGenerator, TaskTag, ThreadId};
use agos_kernel::*;
use agos_thread::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

#[test]
fn inv_hist_3_inv_hist_5_inv_thr_8_durable_fork_shares_prefix_and_persists_init() {
    // INV-HIST-3 / INV-HIST-5 / INV-THR-8: fork shares Arc prefix with zero copied rows
    // and remains readable after source tombstone.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![
        script_response(&["src-reply"]),
        script_response(&["fork-reply"]),
        script_response(&["fork2-reply"]),
        script_response(&["src-later"]),
    ]);
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_ports(
            &db.path,
            Arc::clone(&driver),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let source_id = kernel
        .create_thread(&bot_id, Some("source".to_owned()), None)
        .unwrap();
    let item = make_user_item(&*ids, &clock, "hello source", Delivery::Steer, true);
    kernel.send(&source_id, item).unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    kernel.flush_storage().unwrap();
    let before = kernel.storage_counts().unwrap();
    assert_eq!(before.messages, 2);

    let fork_id = kernel
        .fork_thread(source_id.clone(), ForkOptions::default())
        .unwrap();
    kernel.flush_storage().unwrap();
    let after_fork = kernel.storage_counts().unwrap();
    assert_eq!(after_fork.threads, before.threads + 1);
    assert_eq!(after_fork.forks, before.forks + 1);
    // INV-HIST-5: fork init copies zero prefix message rows; only its own
    // ForkHint canonical special block is appended.
    assert_eq!(after_fork.messages, before.messages + 1);
    assert!(after_fork.event_log > before.event_log);

    // Arc sharing: fork head parent is the exact source head Arc.
    let source_handle = kernel.thread_handle(&source_id).unwrap();
    let fork_handle = kernel.thread_handle(&fork_id).unwrap();
    let source_head = source_handle.chain_head().unwrap();
    let fork_head = fork_handle.chain_head().unwrap();
    assert!(Arc::ptr_eq(
        fork_head.parent.as_ref().unwrap(),
        &source_head
    ));
    let prefix = kernel
        .thread_history(&bot_id, &fork_id, HistoryQuery::default())
        .unwrap();
    assert_eq!(prefix.page.messages.len(), 3);
    assert!(
        prefix
            .page
            .messages
            .iter()
            .all(|message| message.thread_id == fork_id)
    );
    assert!(matches!(
        prefix.page.messages[2].content.as_slice(),
        [agos_domain::ContentBlock::Special(special)]
            if special.kind == agos_domain::SpecialKind::ForkHint
    ));

    // Fork runs independently and appends only own tail.
    let fork_item = make_user_item(&*ids, &clock, "hello fork", Delivery::Steer, true);
    kernel.send(&fork_id, fork_item).unwrap();
    assert!(observer.wait_count(2, Duration::from_secs(5)));
    kernel.flush_storage().unwrap();
    let source_history = kernel
        .thread_history(&bot_id, &source_id, HistoryQuery::default())
        .unwrap();
    assert_eq!(source_history.page.messages.len(), 2);
    let fork_history = kernel
        .thread_history(&bot_id, &fork_id, HistoryQuery::default())
        .unwrap();
    assert_eq!(fork_history.page.messages.len(), 5);

    // Fork-of-fork captures fork head without expanding the chain.
    let fork2_id = kernel
        .fork_thread(fork_id.clone(), ForkOptions::default())
        .unwrap();
    kernel.flush_storage().unwrap();
    let fork_handle_after = kernel.thread_handle(&fork_id).unwrap();
    let fork2_handle = kernel.thread_handle(&fork2_id).unwrap();
    let fork_head_after = fork_handle_after.chain_head().unwrap();
    let fork2_head = fork2_handle.chain_head().unwrap();
    assert!(Arc::ptr_eq(
        fork2_head.parent.as_ref().unwrap(),
        &fork_head_after
    ));
    let fork2_history = kernel
        .thread_history(&bot_id, &fork2_id, HistoryQuery::default())
        .unwrap();
    assert_eq!(fork2_history.page.messages.len(), 6);
    let fork2_item = make_user_item(&*ids, &clock, "hello fork2", Delivery::Steer, true);
    kernel.send(&fork2_id, fork2_item).unwrap();
    assert!(observer.wait_count(3, Duration::from_secs(5)));

    // Source append after fork does not change fork prefixes.
    let source_item = make_user_item(&*ids, &clock, "source later", Delivery::Steer, true);
    kernel.send(&source_id, source_item).unwrap();
    assert!(observer.wait_count(4, Duration::from_secs(5)));
    assert_eq!(
        kernel
            .thread_history(&bot_id, &fork_id, HistoryQuery::default())
            .unwrap()
            .page
            .messages
            .len(),
        5
    );
    assert_eq!(
        kernel
            .thread_history(&bot_id, &source_id, HistoryQuery::default())
            .unwrap()
            .page
            .messages
            .len(),
        4
    );
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);

    // Restart: fork prefixes remain readable; deleting source tombstone keeps them readable.
    let clock2 = manual_clock();
    let ids2 = deterministic_ids();
    let driver2 = mock_driver(vec![]);
    let kernel2 = assemble(
        new_ports(
            &db.path,
            driver2,
            &clock2,
            &ids2,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(
        kernel2
            .thread_history(&bot_id, &fork_id, HistoryQuery::default())
            .unwrap()
            .page
            .messages
            .len(),
        5
    );
    assert_eq!(
        kernel2
            .thread_history(&bot_id, &fork2_id, HistoryQuery::default())
            .unwrap()
            .page
            .messages
            .len(),
        8
    );
    kernel2
        .delete_thread(&source_id, Some("tombstone".to_owned()))
        .unwrap();
    assert_eq!(
        kernel2
            .thread_history(&bot_id, &fork_id, HistoryQuery::default())
            .unwrap()
            .page
            .messages
            .len(),
        5
    );
    assert_eq!(
        kernel2.get_thread(&source_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel2.get_thread(&fork_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel2.get_thread(&fork2_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    kernel2.flush_storage().unwrap();
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_bot_3_inv_pers_9_inv_thr_4_ephemeral_task_zero_rows_and_retire_idempotent() {
    // INV-BOT-3 / INV-PERS-9 / INV-THR-4: ephemeral tasks write zero storage rows,
    // retire in O(1) idempotently, and disappear across restart.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![script_response(&["ok"])]);
    let kernel = assemble(
        new_ports(&db.path, driver, &clock, &ids, RuntimeHostConfig::default()),
        KernelHooks::default(),
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let source_id = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel.flush_storage().unwrap();
    let baseline = kernel.storage_counts().unwrap();
    let hook_host = kernel.hook_host();
    let task_id = hook_host
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "task-a".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: source_id.clone(),
            },
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                hint: Some(HintSpec::new("task hint")),
                task_tag: Some(TaskTag::new("task-a")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let fresh_id = hook_host
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "task-b".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                task_tag: Some(TaskTag::new("task-b")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    // INV-KER-5: internal tasks are real scheduler threads created via TaskSpec.
    let metrics = kernel.scheduler_metrics().unwrap();
    assert!(metrics.threads.ephemeral >= 2);
    let info = kernel.get_thread(&task_id).unwrap();
    assert_eq!(info.durability, Durability::Ephemeral);
    assert_eq!(info.ownership, Ownership::SourceSubthread);
    let task_handle = kernel.thread_handle(&task_id).unwrap();
    assert!(task_handle.initial_batch().is_none());
    assert!(task_handle.logical_messages().len() == 1); // init hint only
    kernel.flush_storage().unwrap();
    let after_spawn = kernel.storage_counts().unwrap();
    assert_eq!(after_spawn, baseline);

    hook_host.retire_thread(&task_id).unwrap();
    hook_host.retire_thread(&task_id).unwrap();
    hook_host.retire_thread(&fresh_id).unwrap();
    hook_host.retire_thread(&fresh_id).unwrap();
    assert!(kernel.get_thread(&task_id).is_err());
    assert!(kernel.get_thread(&fresh_id).is_err());
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), baseline);

    // Ephemeral thread disappears across restart.
    let active_fresh = hook_host
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "survivor?".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);
    let clock2 = manual_clock();
    let ids2 = deterministic_ids();
    let kernel2 = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock2,
            &ids2,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert!(kernel2.get_thread(&active_fresh).is_err());
    assert_eq!(kernel2.storage_counts().unwrap(), baseline);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_thr_8_spawn_task_thread_from_source_lane_returns_reentrant() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![]);
    let hook_host_slot: Arc<Mutex<Option<Arc<dyn HookHost>>>> = Arc::new(Mutex::new(None));
    let result_slot: Arc<Mutex<Option<Result<ThreadId, HostError>>>> = Arc::new(Mutex::new(None));
    let bot_slot: Arc<Mutex<Option<BotId>>> = Arc::new(Mutex::new(None));
    let source_slot: Arc<Mutex<Option<ThreadId>>> = Arc::new(Mutex::new(None));
    struct ReentrantGate {
        hook_host: Arc<Mutex<Option<Arc<dyn HookHost>>>>,
        bot: Arc<Mutex<Option<BotId>>>,
        source: Arc<Mutex<Option<ThreadId>>>,
        result: Arc<Mutex<Option<Result<ThreadId, HostError>>>>,
        gate_id: GateId,
    }
    impl PreResponseGate for ReentrantGate {
        fn prepare_turn(&self, ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            let hook_host = self.hook_host.lock().unwrap().clone().unwrap();
            let source = self
                .source
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| ctx.thread_id.clone());
            let bot = self.bot.lock().unwrap().clone().unwrap();
            let outcome = hook_host.spawn_task_thread(TaskSpec {
                bot_id: bot,
                title: "reentrant".to_owned(),
                origin: TaskOrigin::ForkFrom { source },
                options: ForkOptions {
                    durability: Durability::Ephemeral,
                    ..ForkOptions::default()
                },
            });
            *self.result.lock().unwrap() = Some(outcome);
            GateDecision::Pending(self.gate_id.clone())
        }
    }
    let gate_id = ids.next_gate_id();
    let gate = Arc::new(ReentrantGate {
        hook_host: Arc::clone(&hook_host_slot),
        bot: Arc::clone(&bot_slot),
        source: Arc::clone(&source_slot),
        result: Arc::clone(&result_slot),
        gate_id,
    });
    let hooks = KernelHooks {
        pre_response_gates: vec![gate as Arc<dyn PreResponseGate>],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_memory_ports(driver, &clock, &ids, RuntimeHostConfig::default()),
        hooks,
    )
    .unwrap();
    *hook_host_slot.lock().unwrap() = Some(kernel.hook_host());
    let bot_id = kernel.create_bot(None, None).unwrap();
    *bot_slot.lock().unwrap() = Some(bot_id.clone());
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    *source_slot.lock().unwrap() = Some(thread_id.clone());
    let item = make_user_item(&*ids, &clock, "trigger", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        result_slot.lock().unwrap().is_some()
    }));
    let result = result_slot.lock().unwrap().take().unwrap();
    assert_eq!(result, Err(HostError::Reentrant));
    kernel.shutdown().unwrap();
}

#[test]
fn fork_priority_resolution_clamps_source_subthreads_and_honors_floor_fixed() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, Some(100)).unwrap();
    let source = kernel.create_thread(&bot_id, None, None).unwrap();
    assert_eq!(kernel.get_thread(&source).unwrap().priority, 100);
    let equal = kernel
        .fork_thread(source.clone(), ForkOptions::default())
        .unwrap();
    assert_eq!(kernel.get_thread(&equal).unwrap().priority, 100);
    let clamped = kernel
        .fork_thread(
            source.clone(),
            ForkOptions {
                priority: PriorityPolicy::Fixed(10),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    assert_eq!(kernel.get_thread(&clamped).unwrap().priority, 100);
    let floor = kernel
        .fork_thread(
            source.clone(),
            ForkOptions {
                priority: PriorityPolicy::LowFloor(200),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    assert_eq!(kernel.get_thread(&floor).unwrap().priority, 200);
    let floor_below_source = kernel
        .fork_thread(
            source.clone(),
            ForkOptions {
                priority: PriorityPolicy::LowFloor(50),
                ..ForkOptions::default()
            },
        )
        .unwrap();
    assert_eq!(
        kernel.get_thread(&floor_below_source).unwrap().priority,
        100
    );
    let fresh_low = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "fresh-low".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::Fixed(10),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    assert_eq!(kernel.get_thread(&fresh_low).unwrap().priority, 10);
    let fresh_default = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "fresh-default".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::LowFloor(200),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    assert_eq!(kernel.get_thread(&fresh_default).unwrap().priority, 200);
    let fresh_floor_low = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "fresh-floor-low".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::LowFloor(50),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    assert_eq!(kernel.get_thread(&fresh_floor_low).unwrap().priority, 100);
    kernel.shutdown().unwrap();
}
