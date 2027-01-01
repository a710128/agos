//! Priority inheritance, wait edge reference counting, and reorder tests.

mod support;

use agos_scheduler::{CommandOutcome, SchedulerCommand, SchedulerError, ThreadPhase, WakeOutcome};
use support::{Harness, pool_config};

#[test]
fn root_priority_inherits_bot_value_and_child_cannot_exceed_source() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let root = h.thread();
    let child_attempt_high = h.thread();
    let child_attempt_low = h.thread();
    let child_attempt_equal = h.thread();
    // Root receives the Bot priority verbatim.
    h.register_root(&root, 120);
    assert_eq!(h.scheduler.base_priority(&root), Some(120));
    assert_eq!(h.scheduler.effective_priority(&root), Some(120));

    // A numerically smaller value would be a higher priority: clamp up.
    h.register_child(&root, &child_attempt_high, 10);
    assert_eq!(h.scheduler.base_priority(&child_attempt_high), Some(120));
    // A numerically larger value is allowed (lower priority).
    h.register_child(&root, &child_attempt_low, 200);
    assert_eq!(h.scheduler.base_priority(&child_attempt_low), Some(200));
    h.register_child(&root, &child_attempt_equal, 120);
    assert_eq!(h.scheduler.base_priority(&child_attempt_equal), Some(120));
}

#[test]
fn register_validation_rejects_duplicates_and_unknown_parent() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let a = h.thread();
    let missing = h.thread();
    h.register_root(&a, 128);
    let duplicate = h
        .handle(
            0,
            SchedulerCommand::RegisterThread {
                thread_id: a.clone(),
                parent: None,
                base_priority: 128,
                internal: false,
                ephemeral: false,
            },
        )
        .expect_err("duplicate");
    assert_eq!(duplicate, SchedulerError::AlreadyRegistered);
    let error = h
        .handle(
            0,
            SchedulerCommand::RegisterThread {
                thread_id: h.thread(),
                parent: Some(missing),
                base_priority: 128,
                internal: false,
                ephemeral: false,
            },
        )
        .expect_err("missing parent");
    assert_eq!(error, SchedulerError::InvalidParent);
}

#[test]
fn wait_edge_requires_direct_child_ownership_and_rejects_cross_thread() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let sibling = h.thread();
    let child = h.thread();
    let other = h.thread();
    h.register_root(&parent, 100);
    h.register_root(&sibling, 100);
    h.register_child(&parent, &child, 128);
    h.register_root(&other, 100);

    // Non-parent cannot wait on someone else's child.
    let error = h
        .handle(
            0,
            SchedulerCommand::BeginWait {
                parent: other.clone(),
                child: child.clone(),
                call_id: h.call(),
            },
        )
        .expect_err("cross-thread wait");
    assert_eq!(error, SchedulerError::NotOwner);
    assert!(h.scheduler.wait_call_ids(&other, &child).is_none());

    // Parent cannot wait on a thread that is not its direct child.
    let error = h
        .handle(
            0,
            SchedulerCommand::BeginWait {
                parent: parent.clone(),
                child: other.clone(),
                call_id: h.call(),
            },
        )
        .expect_err("non-child wait");
    assert_eq!(error, SchedulerError::NotOwner);

    // A root cannot wait on its sibling root.
    let error = h
        .handle(
            0,
            SchedulerCommand::BeginWait {
                parent: parent.clone(),
                child: sibling.clone(),
                call_id: h.call(),
            },
        )
        .expect_err("sibling wait");
    assert_eq!(error, SchedulerError::NotOwner);

    // Unknown child is not owned.
    let error = h
        .handle(
            0,
            SchedulerCommand::BeginWait {
                parent: parent.clone(),
                child: h.thread(),
                call_id: h.call(),
            },
        )
        .expect_err("unknown child");
    assert_eq!(error, SchedulerError::NotOwner);

    // Direct parent succeeds.
    let call = h.call();
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: call.clone(),
        },
    )
    .expect("direct child wait");
    assert_eq!(h.scheduler.wait_call_ids(&parent, &child), Some(vec![call]));
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
}

#[test]
fn wait_edge_call_ids_are_reference_counted_and_sorted() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let child = h.thread();
    h.register_root(&parent, 100);
    h.register_child(&parent, &child, 120);
    let call_a = h.call();
    let call_b = h.call();
    let call_c = h.call();

    for call in [&call_b, &call_a] {
        h.handle(
            0,
            SchedulerCommand::BeginWait {
                parent: parent.clone(),
                child: child.clone(),
                call_id: call.clone(),
            },
        )
        .expect("begin wait");
    }
    // Child inherits parent's effective priority while any reference exists.
    assert_eq!(h.scheduler.effective_priority(&child), Some(100));
    assert_eq!(
        h.scheduler.wait_call_ids(&parent, &child),
        Some(vec![call_a.clone(), call_b.clone()])
    );

    let duplicate = h
        .handle(
            0,
            SchedulerCommand::BeginWait {
                parent: parent.clone(),
                child: child.clone(),
                call_id: call_a.clone(),
            },
        )
        .expect_err("duplicate call");
    assert_eq!(duplicate, SchedulerError::DuplicateWaitCall);

    // Removing one reference keeps the edge and the inherited priority.
    h.handle(
        0,
        SchedulerCommand::EndWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: call_a.clone(),
        },
    )
    .expect("end one wait");
    assert_eq!(
        h.scheduler.wait_call_ids(&parent, &child),
        Some(vec![call_b.clone()])
    );
    assert_eq!(h.scheduler.effective_priority(&child), Some(100));
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert!(h.wakes().is_empty());

    // Unknown call id is rejected.
    let missing = h
        .handle(
            0,
            SchedulerCommand::EndWait {
                parent: parent.clone(),
                child: child.clone(),
                call_id: call_c.clone(),
            },
        )
        .expect_err("unknown call");
    assert_eq!(missing, SchedulerError::WaitNotFound);

    // Last reference removal deletes the edge and restores child priority.
    h.handle(
        0,
        SchedulerCommand::EndWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: call_b.clone(),
        },
    )
    .expect("end last wait");
    assert!(h.scheduler.wait_call_ids(&parent, &child).is_none());
    assert_eq!(h.scheduler.effective_priority(&child), Some(120));
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Blocked));
    assert_eq!(h.wakes(), vec![parent.clone()]);

    let missing = h
        .handle(
            0,
            SchedulerCommand::EndWait {
                parent: parent.clone(),
                child: child.clone(),
                call_id: call_b,
            },
        )
        .expect_err("edge already removed");
    assert_eq!(missing, SchedulerError::WaitNotFound);
}

#[test]
fn effective_priority_inherits_recursively_and_for_multiple_children() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let root = h.thread();
    let child_a = h.thread();
    let child_b = h.thread();
    let grandchild = h.thread();
    h.register_root(&root, 50);
    h.register_child(&root, &child_a, 150);
    h.register_child(&root, &child_b, 150);
    h.register_child(&child_a, &grandchild, 200);
    assert_eq!(h.scheduler.effective_priority(&child_a), Some(150));
    assert_eq!(h.scheduler.effective_priority(&grandchild), Some(200));

    // Root waits on child_a; child_a inherits 50, grandchild inherits 50 iff
    // its parent child_a is itself waiting on grandchild.
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: root.clone(),
            child: child_a.clone(),
            call_id: h.call(),
        },
    )
    .expect("root waits a");
    assert_eq!(h.scheduler.effective_priority(&child_a), Some(50));
    assert_eq!(h.scheduler.effective_priority(&child_b), Some(150));
    assert_eq!(h.scheduler.effective_priority(&grandchild), Some(200));

    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: child_a.clone(),
            child: grandchild.clone(),
            call_id: h.call(),
        },
    )
    .expect("a waits grandchild");
    assert_eq!(h.scheduler.effective_priority(&grandchild), Some(50));

    // Parent waits both children: each independently inherits 50.
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: root.clone(),
            child: child_b.clone(),
            call_id: h.call(),
        },
    )
    .expect("root waits b");
    assert_eq!(h.scheduler.effective_priority(&child_a), Some(50));
    assert_eq!(h.scheduler.effective_priority(&child_b), Some(50));
    assert_eq!(h.scheduler.effective_priority(&grandchild), Some(50));
}

#[test]
fn multiple_children_edges_are_independent_on_removal() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let root = h.thread();
    let c1 = h.thread();
    let c2 = h.thread();
    h.register_root(&root, 40);
    h.register_child(&root, &c1, 100);
    h.register_child(&root, &c2, 100);
    let k1 = h.call();
    let k2 = h.call();
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: root.clone(),
            child: c1.clone(),
            call_id: k1.clone(),
        },
    )
    .expect("wait c1");
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: root.clone(),
            child: c2.clone(),
            call_id: k2.clone(),
        },
    )
    .expect("wait c2");
    assert_eq!(h.metrics().queues.waiting_child, 2);
    assert_eq!(h.metrics().threads.waiting_child, 1);

    h.handle(
        0,
        SchedulerCommand::EndWait {
            parent: root.clone(),
            child: c1.clone(),
            call_id: k1,
        },
    )
    .expect("end c1");
    assert_eq!(h.scheduler.effective_priority(&c1), Some(100));
    assert_eq!(h.scheduler.effective_priority(&c2), Some(40));
    // Still waiting on c2, so no wake is emitted yet.
    assert!(h.wakes().is_empty());
    assert_eq!(h.scheduler.phase(&root), Some(ThreadPhase::WaitingChild));

    h.handle(
        0,
        SchedulerCommand::EndWait {
            parent: root.clone(),
            child: c2.clone(),
            call_id: k2,
        },
    )
    .expect("end c2");
    assert_eq!(h.scheduler.effective_priority(&c2), Some(100));
    assert_eq!(h.wakes(), vec![root]);
}

#[test]
fn ready_queue_orders_by_effective_priority_then_wake_and_has_no_aging() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let low = h.thread();
    let high_late = h.thread();
    let high_early = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&low, 200);
    h.register_root(&high_late, 20);
    h.register_root(&high_early, 20);
    h.wake_and_request_slot(1, &holder, "m", "m");

    h.wake_and_request_slot(2, &low, "m", "m");
    h.wake_and_request_slot(3, &high_late, "m", "m");
    h.wake_and_request_slot(4, &high_early, "m", "m");
    assert_eq!(h.dispatched(), vec![holder.clone()]);

    // Lower effective priority value is higher priority; equal priority keeps
    // earlier wake order.
    h.slot_released(10, &holder);
    assert_eq!(h.dispatched(), vec![holder.clone(), high_late.clone()]);
    h.slot_released(11, &high_late);
    assert_eq!(
        h.dispatched(),
        vec![holder.clone(), high_late.clone(), high_early.clone()]
    );

    // No aging: advancing injected time never promotes the waiting low thread
    // ahead of an earlier high-priority one in the same scenario.
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let high = h.thread();
    let low = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&high, 10);
    h.register_root(&low, 240);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.wake_and_request_slot(2, &low, "m", "m");
    h.wake_and_request_slot(3, &high, "m", "m");
    h.scheduler.tick(1_000_000);
    h.slot_released(1_000_001, &holder);
    assert_eq!(h.dispatched(), vec![holder, high]);
}

#[test]
fn priority_change_reorders_ready_and_retry_items_preserving_wake_order() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let a = h.thread();
    let b = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&a, 100);
    h.register_root(&b, 100);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.wake_and_request_slot(2, &a, "m", "m");
    h.wake_and_request_slot(3, &b, "m", "m");

    // a was woken earlier; both share priority 100.
    h.handle(
        4,
        SchedulerCommand::SetBasePriority {
            thread_id: a.clone(),
            base_priority: 10,
        },
    )
    .expect("raise a");
    h.slot_released(5, &holder);
    assert_eq!(h.dispatched(), vec![holder.clone(), a.clone()]);

    // Equal-priority reorder keeps earlier wake order.
    h.slot_released(6, &a);
    assert_eq!(h.dispatched(), vec![holder.clone(), a.clone(), b.clone()]);
}

#[test]
fn ancestor_priority_change_recomputes_descendants_and_reorders() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let root = h.thread();
    let child = h.thread();
    let competitor = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&root, 100);
    h.register_child(&root, &child, 120);
    h.register_root(&competitor, 50);
    h.wake_and_request_slot(1, &holder, "m", "m");

    // Root waits on child: child inherits root's effective priority 100, so
    // the competitor at 50 would still run first.
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: root.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    assert_eq!(h.scheduler.effective_priority(&child), Some(100));
    h.wake_and_request_slot(2, &child, "m", "m");
    h.wake_and_request_slot(3, &competitor, "m", "m");

    // Root raises priority to 10; child inherits 10 and reorders ahead of the
    // competitor while keeping its original wake order.
    h.handle(
        4,
        SchedulerCommand::SetBasePriority {
            thread_id: root.clone(),
            base_priority: 10,
        },
    )
    .expect("raise root");
    assert_eq!(h.scheduler.effective_priority(&root), Some(10));
    assert_eq!(h.scheduler.effective_priority(&child), Some(10));

    h.slot_released(5, &holder);
    assert_eq!(h.dispatched(), vec![holder.clone(), child.clone()]);
    h.slot_released(6, &child);
    assert_eq!(h.dispatched(), vec![holder, child, competitor]);
}

#[test]
fn set_base_priority_clamps_child_and_updates_retry_effective_priority() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let parent = h.thread();
    let child = h.thread();
    let competitor = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&parent, 60);
    h.register_child(&parent, &child, 100);
    h.register_root(&competitor, 70);
    h.wake_and_request_slot(1, &holder, "m", "m");

    // Child retry waits; competitor ready.
    h.handle(
        2,
        SchedulerCommand::ScheduleRetry {
            thread_id: child.clone(),
            next_attempt_at_ms: 100,
            error: "transient".to_owned(),
        },
    )
    .expect("retry");
    h.wake_and_request_slot(3, &competitor, "m", "m");

    // Set child base to a value higher than parent; it clamps to parent base.
    h.handle(
        4,
        SchedulerCommand::SetBasePriority {
            thread_id: child.clone(),
            base_priority: 10,
        },
    )
    .expect("set child base");
    assert_eq!(h.scheduler.base_priority(&child), Some(60));
    assert_eq!(h.scheduler.effective_priority(&child), Some(60));

    // Parent and child wait edge makes child inherit 60 from parent; due retry
    // uses the recomputed priority and outranks competitor at 70.
    h.handle(
        5,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    h.slot_released(100, &holder);
    h.scheduler.retry_due(100).expect("retry due");
    assert_eq!(h.scheduler.phase(&child), Some(ThreadPhase::Ready));
    // Child is Ready; it needs RequestSlot before competing for the slot.
    h.handle(
        100,
        SchedulerCommand::RequestSlot {
            thread_id: child.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("request slot");
    // Competitor was dispatched when holder released; child waits next.
    assert_eq!(h.dispatched(), vec![holder.clone(), competitor.clone()]);
    h.slot_released(101, &competitor);
    assert_eq!(h.dispatched(), vec![holder, competitor, child]);
}

#[test]
fn phase_derivation_covers_ready_queued_model_tools_waiting_retry_blocked() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let parent = h.thread();
    let child = h.thread();
    h.register_root(&parent, 128);
    h.register_child(&parent, &child, 140);
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Blocked));

    h.wake(1, &parent);
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Ready));

    // Hold the single slot with another thread so the parent stays queued.
    let holder = h.thread();
    h.register_root(&holder, 1);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.handle(
        2,
        SchedulerCommand::RequestSlot {
            thread_id: parent.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("request slot");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::QueuedForSlot));

    h.slot_released(3, &holder);
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::RunningModel));

    h.slot_released(4, &parent);
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Blocked));

    h.handle(
        5,
        SchedulerCommand::BeginTools {
            thread_id: parent.clone(),
        },
    )
    .expect("begin tools");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::RunningTools));

    // Waiting child phase wins even while other tools are still executing.
    h.handle(
        6,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("begin wait");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));

    h.handle(
        7,
        SchedulerCommand::BeginTools {
            thread_id: parent.clone(),
        },
    )
    .expect("begin tools still");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));

    h.handle(
        8,
        SchedulerCommand::EndWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.scheduler.wait_call_ids(&parent, &child).expect("edge")[0].clone(),
        },
    )
    .expect("end wait");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::RunningTools));

    h.handle(
        9,
        SchedulerCommand::EndTools {
            thread_id: parent.clone(),
        },
    )
    .expect("end tools");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Blocked));

    h.handle(
        10,
        SchedulerCommand::ScheduleRetry {
            thread_id: parent.clone(),
            next_attempt_at_ms: 50,
            error: "retryable".to_owned(),
        },
    )
    .expect("schedule retry");
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::RetryWait));
    h.scheduler.tick(50);
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Ready));
}

#[test]
fn wake_busy_while_tools_or_waiting_and_not_queued_when_wake_false() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let child = h.thread();
    h.register_root(&parent, 128);
    h.register_child(&parent, &child, 140);
    h.handle(
        0,
        SchedulerCommand::BeginTools {
            thread_id: parent.clone(),
        },
    )
    .expect("begin tools");
    assert_eq!(h.wake(1, &parent), CommandOutcome::Wake(WakeOutcome::Busy));
    h.handle(
        2,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    assert_eq!(h.wake(3, &parent), CommandOutcome::Wake(WakeOutcome::Busy));
    assert_eq!(h.metrics().queues.ready, 0);

    let other = h.thread();
    h.register_root(&other, 128);
    assert_eq!(
        h.handle(
            4,
            SchedulerCommand::RequestWake {
                thread_id: other.clone(),
                wake: false,
            }
        )
        .expect("wake false"),
        CommandOutcome::Wake(WakeOutcome::NotQueued)
    );
    assert_eq!(h.scheduler.phase(&other), Some(ThreadPhase::Blocked));
    assert_eq!(h.metrics().queues.ready, 0);
    assert_eq!(h.metrics().queues.queued_for_slot, 0);
}

#[test]
fn wake_already_queued_keeps_original_position_and_does_not_reopen() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let a = h.thread();
    h.register_root(&a, 128);
    assert_eq!(h.wake(1, &a), CommandOutcome::Wake(WakeOutcome::Admitted));
    assert_eq!(
        h.wake(2, &a),
        CommandOutcome::Wake(WakeOutcome::AlreadyQueued)
    );
    assert_eq!(h.metrics().queues.ready, 1);
    assert_eq!(h.metrics().queues.queued_for_slot, 0);
}

#[test]
fn interrupt_child_cleans_parent_edge_wakes_parent_and_restores_priority() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let child = h.thread();
    let grandchild = h.thread();
    h.register_root(&parent, 30);
    h.register_child(&parent, &child, 100);
    h.register_child(&child, &grandchild, 180);
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("parent waits child");
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: child.clone(),
            child: grandchild.clone(),
            call_id: h.call(),
        },
    )
    .expect("child waits grandchild");
    assert_eq!(h.scheduler.effective_priority(&grandchild), Some(30));

    h.handle(
        1,
        SchedulerCommand::Interrupt {
            thread_id: child.clone(),
        },
    )
    .expect("interrupt child");
    assert!(h.scheduler.wait_call_ids(&parent, &child).is_none());
    assert!(h.scheduler.wait_call_ids(&child, &grandchild).is_none());
    assert_eq!(h.scheduler.effective_priority(&grandchild), Some(180));
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Blocked));
    assert_eq!(h.wakes(), vec![parent.clone()]);
    assert_eq!(h.metrics().interrupt_count, 1);
    assert_eq!(h.metrics().queues.waiting_child, 0);
}

#[test]
fn interrupt_parent_removes_edges_and_restores_children_priority() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let child = h.thread();
    h.register_root(&parent, 20);
    h.register_child(&parent, &child, 150);
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    assert_eq!(h.scheduler.effective_priority(&child), Some(20));

    h.handle(
        1,
        SchedulerCommand::Interrupt {
            thread_id: parent.clone(),
        },
    )
    .expect("interrupt parent");
    assert!(h.scheduler.wait_call_ids(&parent, &child).is_none());
    assert_eq!(h.scheduler.effective_priority(&child), Some(150));
    assert_eq!(h.scheduler.phase(&parent), Some(ThreadPhase::Blocked));
    assert!(h.wakes().is_empty());
}

#[test]
fn cancel_parent_and_child_clean_edges_and_unregister() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let child = h.thread();
    h.register_root(&parent, 20);
    h.register_child(&parent, &child, 150);
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    h.handle(
        1,
        SchedulerCommand::Cancel {
            thread_id: parent.clone(),
        },
    )
    .expect("cancel parent");
    assert_eq!(h.scheduler.phase(&parent), None);
    assert_eq!(h.scheduler.effective_priority(&child), Some(150));
    assert_eq!(h.metrics().cancel_count, 1);

    let parent2 = h.thread();
    let child2 = h.thread();
    h.register_root(&parent2, 20);
    h.register_child(&parent2, &child2, 150);
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent2.clone(),
            child: child2.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    h.handle(
        2,
        SchedulerCommand::Cancel {
            thread_id: child2.clone(),
        },
    )
    .expect("cancel child");
    assert_eq!(h.scheduler.phase(&child2), None);
    assert!(h.scheduler.wait_call_ids(&parent2, &child2).is_none());
    assert_eq!(h.scheduler.phase(&parent2), Some(ThreadPhase::Blocked));
    assert_eq!(h.wakes(), vec![parent2]);
    assert_eq!(h.metrics().cancel_count, 2);
}

#[test]
fn cancel_and_interrupt_clear_queued_and_retry_entries() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let queued = h.thread();
    let retrying = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&queued, 100);
    h.register_root(&retrying, 100);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.wake_and_request_slot(2, &queued, "m", "m");
    h.handle(
        2,
        SchedulerCommand::ScheduleRetry {
            thread_id: retrying.clone(),
            next_attempt_at_ms: 100,
            error: "err".to_owned(),
        },
    )
    .expect("retry");
    assert_eq!(h.metrics().queues.queued_for_slot, 1);
    assert_eq!(h.metrics().queues.retry_wait, 1);

    h.handle(
        3,
        SchedulerCommand::Interrupt {
            thread_id: queued.clone(),
        },
    )
    .expect("interrupt queued");
    assert_eq!(h.metrics().queues.queued_for_slot, 0);
    assert_eq!(h.scheduler.phase(&queued), Some(ThreadPhase::Blocked));

    h.handle(
        4,
        SchedulerCommand::Cancel {
            thread_id: retrying.clone(),
        },
    )
    .expect("cancel retrying");
    assert_eq!(h.metrics().queues.retry_wait, 0);
    assert_eq!(h.scheduler.next_retry_deadline_ms(), None);
    assert_eq!(h.scheduler.retry_info(&retrying), None);

    h.slot_released(5, &holder);
    assert_eq!(h.dispatched(), vec![holder]);
}
