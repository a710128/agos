#![allow(missing_docs)]
mod support;

use agos_bot::BotStatus;
use agos_domain::{
    BotId, Delivery, DeterministicIdGenerator, GateId, IdGenerator, ThreadId, TurnSettled,
};
use agos_kernel::*;
use agos_runtime_host::ManualClock;
use agos_storage::{Storage, StorageOptions};
use agos_thread::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

struct LoggingRuntime {
    log: Arc<Mutex<Vec<String>>>,
}

impl ExtensionRuntime for LoggingRuntime {
    fn name(&self) -> &str {
        "logging"
    }

    fn bot_created(&self, bot_id: &BotId) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("bot_created:{}", bot_id.as_str()));
        Ok(())
    }

    fn bot_deleted(&self, bot_id: &BotId) -> Result<(), ExtError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("bot_deleted:{}", bot_id.as_str()));
        Ok(())
    }

    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), ExtError> {
        for id in closed_threads {
            self.log
                .lock()
                .unwrap()
                .push(format!("converge:{}", id.as_str()));
        }
        Ok(())
    }
}

struct LoggingObserver {
    log: Arc<Mutex<Vec<String>>>,
}

impl LifecycleObserver for LoggingObserver {
    fn on_turn_settled(&self, _settled: &TurnSettled) {}

    fn on_thread_closed(&self, _bot_id: &BotId, thread_id: &ThreadId) {
        self.log
            .lock()
            .unwrap()
            .push(format!("closed:{}", thread_id.as_str()));
    }
}

#[test]
fn inv_bot_1_inv_bot_2_inv_bot_4_bot_delete_gates_and_cascades_in_plan_order() {
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let log = Arc::new(Mutex::new(Vec::new()));
    let hooks = KernelHooks {
        lifecycle_hooks: vec![Arc::new(LoggingObserver {
            log: Arc::clone(&log),
        }) as Arc<dyn LifecycleObserver>],
        extension_runtimes: vec![Arc::new(LoggingRuntime {
            log: Arc::clone(&log),
        }) as Arc<dyn ExtensionRuntime>],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    assert!(
        log.lock()
            .unwrap()
            .contains(&format!("bot_created:{}", bot_id.as_str()))
    );
    let source = kernel.create_thread(&bot_id, None, None).unwrap();
    let child1 = kernel
        .fork_thread(source.clone(), ForkOptions::default())
        .unwrap();
    let child2 = kernel
        .fork_thread(source.clone(), ForkOptions::default())
        .unwrap();
    let detached = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "detached".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Durable,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let ephemeral_child = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "ephemeral".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: source.clone(),
            },
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    log.lock().unwrap().clear();

    kernel.delete_bot(&bot_id, Some("bye".to_owned())).unwrap();
    let entries = log.lock().unwrap().clone();
    let bot_deleted_pos = entries
        .iter()
        .position(|entry| entry.starts_with("bot_deleted:"))
        .expect("bot_deleted notified");
    let closed_positions: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.starts_with("closed:"))
        .map(|(index, _)| index)
        .collect();
    assert!(!closed_positions.is_empty());
    assert!(closed_positions.iter().all(|pos| *pos > bot_deleted_pos));
    let closed_ids: Vec<String> = entries
        .iter()
        .filter_map(|entry| entry.strip_prefix("closed:").map(|s| s.to_owned()))
        .collect();
    let expected = vec![
        source.as_str().to_owned(),
        child1.as_str().to_owned(),
        child2.as_str().to_owned(),
        detached.as_str().to_owned(),
    ];
    assert_eq!(closed_ids, expected);
    for id in [&source, &child1, &child2, &detached] {
        assert_eq!(
            kernel.get_thread(id).unwrap().lifecycle,
            LifecycleState::Deleted
        );
    }
    assert!(kernel.get_thread(&ephemeral_child).is_err());
    assert!(kernel.get_bot(&bot_id).unwrap().is_deleted());
    // Gate rejects new work after bot deletion.
    assert!(kernel.create_thread(&bot_id, None, None).is_err());
    let item = make_user_item(&*ids, &clock, "late", Delivery::Steer, true);
    assert!(kernel.send(&source, item).is_err());
    // Idempotent repeats and missing ids are Ok.
    kernel.delete_bot(&bot_id, None).unwrap();
    kernel.delete_thread(&source, None).unwrap();
    kernel
        .terminate_thread(
            &ThreadId::parse("thr_018f0000-0000-7000-8000-000000000000").unwrap(),
            None,
        )
        .unwrap();
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);

    // Restart: deleted bot/threads stay deleted and no runnable threads remain.
    let kernel2 = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(kernel2.get_bot(&bot_id).unwrap().status, BotStatus::Deleted);
    for id in [&source, &child1, &child2, &detached] {
        assert_eq!(
            kernel2.get_thread(id).unwrap().lifecycle,
            LifecycleState::Deleted
        );
    }
    assert!(kernel2.get_thread(&ephemeral_child).is_err());
    let metrics = kernel2.scheduler_metrics().unwrap();
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.threads.running_tools, 0);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_bot_4_source_subthread_follows_source_and_detached_survives_source_delete() {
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let source = kernel.create_thread(&bot_id, None, None).unwrap();
    let child = kernel
        .fork_thread(source.clone(), ForkOptions::default())
        .unwrap();
    let detached = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "detached".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Durable,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let ephemeral = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "eph".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: source.clone(),
            },
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel
        .delete_thread(&source, Some("gone".to_owned()))
        .unwrap();
    assert_eq!(
        kernel.get_thread(&source).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel.get_thread(&child).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel.get_thread(&detached).unwrap().lifecycle,
        LifecycleState::Active
    );
    assert!(kernel.get_thread(&ephemeral).is_err());
    // Terminate is idempotent and Missing is Ok.
    kernel.terminate_thread(&source, None).unwrap();
    kernel.delete_thread(&source, None).unwrap();
    let missing = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000001").unwrap();
    kernel.terminate_thread(&missing, None).unwrap();
    kernel.delete_thread(&missing, None).unwrap();
    kernel.delete_bot(&bot_id, None).unwrap();
    assert_eq!(
        kernel.get_thread(&detached).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_bot_4_restart_convergence_closes_descendants_of_persisted_tombstone() {
    let db = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let clock = ManualClock::new(START_MS);
    let mut storage = Storage::open_with_options(
        &db.path,
        StorageOptions {
            queue_capacity: 64,
            manual_writer: true,
        },
    )
    .unwrap();
    let bot_id = ids.next_bot_id();
    let source_id = ids.next_thread_id();
    let child_id = ids.next_thread_id();
    let detached_id = ids.next_thread_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    let s1 = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &source_id,
        None,
        vec![thread_created_event(
            &bot_id, &source_id, None, 128, START_MS,
        )],
        vec![],
    );
    let source_head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &source_id,
        Some(s1),
        vec![thread_deleted_event(&bot_id, &source_id, START_MS + 1)],
        vec![],
    );
    let _ = source_head;
    enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
        None,
        vec![thread_created_event(
            &bot_id,
            &child_id,
            Some(source_id.clone()),
            128,
            START_MS,
        )],
        vec![],
    );
    enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &detached_id,
        None,
        vec![thread_created_event(
            &bot_id,
            &detached_id,
            None,
            128,
            START_MS,
        )],
        vec![],
    );
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);

    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &Arc::new(ManualClock::new(START_MS + 10)),
            &Arc::new(DeterministicIdGenerator::new(START_MS + 10)),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(
        kernel.get_thread(&source_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel.get_thread(&child_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel.get_thread(&detached_id).unwrap().lifecycle,
        LifecycleState::Active
    );
    kernel.flush_storage().unwrap();
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.threads.running_tools, 0);
    kernel.shutdown().unwrap();
    drop(kernel);
    let _ = (clock, ids);

    // Second restart: convergence is idempotent and nothing reappears active.
    let kernel2 = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(
        kernel2.get_thread(&source_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert_eq!(
        kernel2.get_thread(&child_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_bot_4_restart_convergence_for_deleted_bot_writes_tombstones() {
    let db = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let mut storage = Storage::open_with_options(
        &db.path,
        StorageOptions {
            queue_capacity: 64,
            manual_writer: true,
        },
    )
    .unwrap();
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        None,
        vec![thread_created_event(
            &bot_id, &thread_id, None, 128, START_MS,
        )],
        vec![],
    );
    enqueue_bot_event(&storage, &bot_id, "deleted", None, 128, START_MS + 1);
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);

    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(kernel.get_bot(&bot_id).unwrap().status, BotStatus::Deleted);
    assert_eq!(
        kernel.get_thread(&thread_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);

    // Reopen and verify storage projection saw thread.deleted too.
    let kernel2 = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(
        kernel2.get_thread(&thread_id).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    assert!(kernel2.storage_counts().unwrap().threads >= 1);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_bot_1_inv_thr_4_interrupt_waits_and_gate_pending_rejects_background() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    struct PendingGate(GateId);
    impl PreResponseGate for PendingGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            GateDecision::Pending(self.0.clone())
        }
    }
    let gate_id = ids.next_gate_id();
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            pre_response_gates: vec![Arc::new(PendingGate(gate_id)) as Arc<dyn PreResponseGate>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "gate me", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert_eq!(
        kernel.thread_handle(&thread_id).unwrap().execution_phase(),
        ExecutionPhase::GatePending
    );
    assert!(matches!(
        kernel.background(&thread_id),
        Err(KernelError::Conflict(_))
    ));
    kernel
        .interrupt(&thread_id, Some("stop".to_owned()))
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.thread_handle(&thread_id).unwrap().execution_phase() == ExecutionPhase::Idle
    }));
    assert_eq!(
        kernel.thread_handle(&thread_id).unwrap().pending_gate_id(),
        None
    );
    assert_eq!(kernel.inbox(&thread_id).unwrap().len(), 1);
    // Cancel/steer/queue inbox controls.
    let inbox_id = kernel.inbox(&thread_id).unwrap()[0].id.clone();
    kernel.steer_inbox(&thread_id, &inbox_id).unwrap();
    kernel.queue_inbox(&thread_id, &inbox_id).unwrap();
    kernel.cancel_inbox(&thread_id, &inbox_id).unwrap();
    assert!(kernel.inbox(&thread_id).unwrap().is_empty());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_thr_5_inv_bot_1_parent_child_wait_edges_reject_non_parent_and_cleanup() {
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let parent = kernel.create_thread(&bot_id, None, None).unwrap();
    let child = kernel
        .fork_thread(parent.clone(), ForkOptions::default())
        .unwrap();
    let sibling = kernel.create_thread(&bot_id, None, None).unwrap();
    let call_id = ids.next_tool_call_id();
    let host = kernel.thread_host();
    assert_eq!(
        host.begin_wait(parent.clone(), child.clone(), call_id.clone()),
        WaitOutcome::Attached
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().queues.waiting_child, 1);
    let other_call = ids.next_tool_call_id();
    assert!(matches!(
        host.begin_wait(sibling.clone(), child.clone(), other_call.clone()),
        WaitOutcome::Rejected { .. }
    ));
    assert_eq!(kernel.scheduler_metrics().unwrap().queues.waiting_child, 1);
    host.end_wait(parent.clone(), child.clone(), call_id);
    assert_eq!(kernel.scheduler_metrics().unwrap().queues.waiting_child, 0);
    // Closing child cleans up any wait edges.
    kernel.delete_thread(&child, None).unwrap();
    assert_eq!(kernel.scheduler_metrics().unwrap().queues.waiting_child, 0);
    kernel.shutdown().unwrap();
}
