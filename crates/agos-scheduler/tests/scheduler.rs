//! Deterministic pure-policy tests for the agos-scheduler crate.
//!
//! Spec: docs/architecture/scheduler.md
//!
//! Tests use injected time values only; there is no real clock, I/O, sleeping,
//! or thread creation anywhere in this test suite.

mod common;

use agos_scheduler::{
    BackgroundOutcome, DEFAULT_BOT_PRIORITY, EndedWaitCall, LifecycleOperation, MAX_PRIORITY,
    MIN_PRIORITY, ModelCompletion, ModelPoolConfig, PRIORITY_COUNT, PriorityQueueMetrics,
    RetryErrorInfo, RetryFailureOutcome, RetryFailureReport, RetryPolicy, Scheduler,
    SchedulerConfig, SchedulerError, SchedulerMetrics, ThreadLifecycle, ThreadPhase,
};
use common::{
    add_child, add_root, add_root_under_bot, bot_id, put_in_tools, scheduler_with, start_running,
    thread_id, turn_id, turn_req, turn_req_for,
};
use std::collections::BTreeSet;

fn default_scheduler() -> Scheduler {
    scheduler_with(SchedulerConfig::default())
}

fn retry_report(code: &str, message: &str) -> RetryFailureReport {
    RetryFailureReport {
        error: RetryErrorInfo {
            agos_code: code.to_owned(),
            message: message.to_owned(),
        },
        retry_after_ms: None,
        is_timeout: false,
    }
}

// INV-SCHED-4: numeric priority model, default Bot priority, root inheritance,
// subthread inheritance/validation, and recursive effective-priority recompute.
#[test]
fn inv_sched_4_priority_model_defaults_inheritance_and_validation() {
    assert_eq!(DEFAULT_BOT_PRIORITY, 128);
    assert_eq!(MIN_PRIORITY, 0);
    assert_eq!(MAX_PRIORITY, 255);
    assert_eq!(PRIORITY_COUNT, 256);

    let mut scheduler = default_scheduler();
    let bot = bot_id(1);
    scheduler.register_bot(bot.clone(), 128).unwrap();
    let root = thread_id(10);

    // Root Thread inherits the Bot priority.
    assert_eq!(
        scheduler.register_root_thread(root.clone(), &bot).unwrap(),
        128
    );
    assert_eq!(scheduler.base_priority(&root), Some(128));
    assert_eq!(scheduler.effective_priority(&root), Some(128));

    // Subthread without explicit priority inherits the parent base priority.
    let inherited = thread_id(11);
    assert_eq!(
        scheduler
            .register_subthread(inherited.clone(), &root, None)
            .unwrap(),
        128
    );
    assert_eq!(scheduler.base_priority(&inherited), Some(128));

    // A specified priority may equal the parent base or be lower priority
    // (numerically greater); only a numerically smaller (higher-priority) value
    // is rejected.
    let equal = thread_id(12);
    assert_eq!(
        scheduler
            .register_subthread(equal.clone(), &root, Some(128))
            .unwrap(),
        128
    );
    assert_eq!(scheduler.base_priority(&equal), Some(128));
    assert_eq!(scheduler.effective_priority(&equal), Some(128));
    let higher = thread_id(13);
    assert_eq!(
        scheduler.register_subthread(higher.clone(), &root, Some(127)),
        Err(SchedulerError::PriorityHigherThanParent {
            parent_base: 128,
            requested: 127,
        })
    );
    let lower = thread_id(14);
    assert_eq!(
        scheduler
            .register_subthread(lower.clone(), &root, Some(129))
            .unwrap(),
        129
    );
    assert_eq!(scheduler.base_priority(&lower), Some(129));
    let lowest = thread_id(15);
    assert_eq!(
        scheduler
            .register_subthread(lowest.clone(), &root, Some(255))
            .unwrap(),
        255
    );
    assert_eq!(scheduler.base_priority(&lowest), Some(255));

    // Priority 0 and 255 boundaries are representable for Bots, roots, and
    // subthreads; a parent at 0 cannot be given a higher-priority child because
    // the range is 0..=255, while equality and lower priorities remain valid.
    let bot_zero = bot_id(2);
    scheduler.register_bot(bot_zero.clone(), 0).unwrap();
    let root_zero = thread_id(16);
    assert_eq!(
        scheduler
            .register_root_thread(root_zero.clone(), &bot_zero)
            .unwrap(),
        0
    );
    assert_eq!(
        scheduler
            .register_subthread(thread_id(22), &root_zero, Some(0))
            .unwrap(),
        0
    );
    assert_eq!(
        scheduler
            .register_subthread(thread_id(23), &root_zero, Some(255))
            .unwrap(),
        255
    );
    let bot_max = bot_id(3);
    scheduler.register_bot(bot_max.clone(), 255).unwrap();
    let root_max = thread_id(17);
    assert_eq!(
        scheduler
            .register_root_thread(root_max.clone(), &bot_max)
            .unwrap(),
        255
    );
    // A child of a priority-255 parent may equal 255 but cannot be higher.
    let child_max_equal = thread_id(18);
    assert_eq!(
        scheduler
            .register_subthread(child_max_equal.clone(), &root_max, Some(255))
            .unwrap(),
        255
    );
    assert_eq!(scheduler.base_priority(&child_max_equal), Some(255));
    assert_eq!(
        scheduler.register_subthread(thread_id(24), &root_max, Some(254)),
        Err(SchedulerError::PriorityHigherThanParent {
            parent_base: 255,
            requested: 254,
        })
    );

    // Duplicate registrations and unknown parents are rejected.
    assert_eq!(
        scheduler.register_bot(bot_id(1), 10),
        Err(SchedulerError::BotAlreadyExists(bot_id(1)))
    );
    assert_eq!(
        scheduler.register_root_thread(thread_id(999), &bot_id(999)),
        Err(SchedulerError::UnknownBot(bot_id(999)))
    );
    assert_eq!(
        scheduler.register_root_thread(root.clone(), &bot),
        Err(SchedulerError::ThreadAlreadyExists(root.clone()))
    );
    assert_eq!(
        scheduler.register_subthread(thread_id(19), &thread_id(999), None),
        Err(SchedulerError::UnknownThread(thread_id(999)))
    );

    // Registering a child under a terminated parent is rejected.
    scheduler
        .apply_lifecycle(&root_zero, LifecycleOperation::Terminate)
        .unwrap();
    assert_eq!(
        scheduler.register_subthread(thread_id(20), &root_zero, None),
        Err(SchedulerError::ThreadNotActive {
            thread_id: root_zero,
            lifecycle: ThreadLifecycle::Terminated,
        })
    );
}

// INV-SCHED-4 and INV-THREAD-5: multi-level recursive inheritance, requeueing
// with preserved wake seq, ancestor base-priority change, and edge removal restore.
#[test]
fn inv_sched_4_inv_thread_5_recursive_inheritance_requeue_and_restore() {
    let mut scheduler = default_scheduler();
    let p = add_root(&mut scheduler, 1, 100, 100);
    let c = add_child(&mut scheduler, &p, 101, Some(150));
    let g = add_child(&mut scheduler, &c, 102, Some(200));
    let x = add_root(&mut scheduler, 2, 103, 120);

    put_in_tools(&mut scheduler, &c, 1, 2, &["call_c"], 0);
    put_in_tools(&mut scheduler, &p, 3, 4, &["call_p"], 0);

    // G starts behind X because its base priority is numerically larger.
    let enqueued_g = scheduler.enqueue_turn(&g, turn_req(5), 100).unwrap();
    scheduler.enqueue_turn(&x, turn_req(6), 110).unwrap();
    assert_eq!(scheduler.ready_order(), vec![x.clone(), g.clone()]);
    assert_eq!(scheduler.effective_priority(&g), Some(200));

    // Two-level wait edges: P waits C, and C waits G.
    let reg_pc = scheduler.begin_child_wait(&p, &c, "call_p").unwrap();
    assert!(reg_pc.edge_created);
    let reg_cg = scheduler.begin_child_wait(&c, &g, "call_c").unwrap();
    assert!(reg_cg.edge_created);
    assert_eq!(scheduler.effective_priority(&c), Some(100));
    assert_eq!(scheduler.effective_priority(&g), Some(100));
    assert_eq!(reg_cg.child_effective_priority, 100);

    // Queued G moved ahead of X while preserving its original wake sequence.
    assert_eq!(scheduler.ready_order(), vec![g.clone(), x.clone()]);
    assert_eq!(scheduler.wait_edge_count(), 2);
    assert_eq!(scheduler.waiting_on(&p), Some(vec![c.clone()]));
    assert_eq!(scheduler.waiting_on(&c), Some(vec![g.clone()]));
    assert_eq!(scheduler.waiters(&c), Some(p.clone()));
    assert_eq!(scheduler.waiters(&g), Some(c.clone()));
    assert_eq!(
        scheduler.wait_call_ids(&p, &c),
        Some(vec!["call_p".to_owned()])
    );
    assert_eq!(
        scheduler.wait_call_ids(&c, &g),
        Some(vec!["call_c".to_owned()])
    );

    // Ancestor base priority change recursively updates C and G and requeues G.
    let update = scheduler.set_base_priority(&p, 50).unwrap();
    assert_eq!(scheduler.effective_priority(&c), Some(50));
    assert_eq!(scheduler.effective_priority(&g), Some(50));
    let changed: BTreeSet<_> = update
        .changes
        .iter()
        .map(|change| change.thread_id.clone())
        .collect();
    assert!(changed.contains(&c));
    assert!(changed.contains(&g));
    assert_eq!(scheduler.ready_order(), vec![g.clone(), x.clone()]);

    // Removing C->G edge restores G to base 200 but keeps P->C edge inherited.
    let ended = scheduler.end_child_wait(&c, &g, "call_c").unwrap();
    assert_eq!(ended.removed_call_ids, vec!["call_c".to_owned()]);
    assert!(ended.edge_removed);
    assert_eq!(scheduler.effective_priority(&c), Some(50));
    assert_eq!(scheduler.effective_priority(&g), Some(200));
    assert_eq!(scheduler.ready_order(), vec![x.clone(), g.clone()]);

    // Re-add the C->G edge; then removing P->C leaves C at base 150, so G
    // now inherits min(200, 150) = 150.
    scheduler.begin_child_wait(&c, &g, "call_c").unwrap();
    assert_eq!(scheduler.effective_priority(&g), Some(50));
    let ended_pc = scheduler.end_child_wait(&p, &c, "call_p").unwrap();
    assert!(ended_pc.edge_removed);
    assert_eq!(scheduler.effective_priority(&c), Some(150));
    assert_eq!(scheduler.effective_priority(&g), Some(150));

    // Child completion removes the last edge and restores G to its base.
    let finished = scheduler.notify_child_turn_finished(&g).unwrap();
    assert_eq!(finished.removed_call_ids, vec!["call_c".to_owned()]);
    assert!(finished.edge_removed);
    assert_eq!(scheduler.effective_priority(&c), Some(150));
    assert_eq!(scheduler.effective_priority(&g), Some(200));
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.waiting_on(&p), Some(Vec::new()));
    assert_eq!(scheduler.waiters(&g), None);

    // An already-finished child cannot be waited on and creates no edge/boost.
    assert_eq!(
        scheduler.begin_child_wait(&c, &g, "call_after_finish"),
        Err(SchedulerError::WaitChildAlreadyFinished { child: g.clone() })
    );
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.effective_priority(&g), Some(200));

    // The preserved wake seq for G is visible on dispatch (wake 1 before X's 2
    // when priorities tie would be used; here verify original wake value).
    let dispatch_g = scheduler
        .dispatch_ready(300)
        .into_iter()
        .find(|dispatch| dispatch.thread_id == g)
        .expect("G dispatched");
    assert_eq!(dispatch_g.wake_seq, enqueued_g.wake_seq);
    let _ = turn_id(0);
}

// INV-SCHED-4 and INV-THREAD-5: waiting is only legal from the direct creator
// parent in a tool phase with an active call; rejected attempts leave no edge.
#[test]
fn inv_sched_4_inv_thread_5_wait_validation_rejects_non_direct_and_leaks() {
    let mut scheduler = default_scheduler();
    let root_a = add_root(&mut scheduler, 1, 200, 100);
    let child_b = add_child(&mut scheduler, &root_a, 201, None);
    let child_c = add_child(&mut scheduler, &root_a, 202, None);
    let grandchild_d = add_child(&mut scheduler, &child_b, 203, None);
    let root_e = add_root(&mut scheduler, 2, 204, 100);

    put_in_tools(&mut scheduler, &root_a, 1, 2, &["call_a"], 0);
    put_in_tools(&mut scheduler, &child_b, 3, 4, &["call_b"], 0);
    put_in_tools(&mut scheduler, &child_c, 5, 6, &["call_c"], 0);
    put_in_tools(&mut scheduler, &root_e, 7, 8, &["call_e"], 0);

    // Sibling, grandparent, cross-thread, and self waits are all rejected.
    assert_eq!(
        scheduler.begin_child_wait(&child_c, &child_b, "call_c"),
        Err(SchedulerError::WaitNotDirectChild {
            parent: child_c.clone(),
            child: child_b.clone(),
        })
    );
    assert_eq!(
        scheduler.begin_child_wait(&root_a, &grandchild_d, "call_a"),
        Err(SchedulerError::WaitNotDirectChild {
            parent: root_a.clone(),
            child: grandchild_d.clone(),
        })
    );
    assert_eq!(
        scheduler.begin_child_wait(&root_e, &child_b, "call_e"),
        Err(SchedulerError::WaitNotDirectChild {
            parent: root_e.clone(),
            child: child_b.clone(),
        })
    );
    assert_eq!(
        scheduler.begin_child_wait(&child_b, &child_b, "call_b"),
        Err(SchedulerError::WaitNotDirectChild {
            parent: child_b.clone(),
            child: child_b.clone(),
        })
    );
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.waiters(&child_b), None);
    assert_eq!(scheduler.waiting_on(&child_c), Some(Vec::new()));
    assert_eq!(scheduler.effective_priority(&child_b), Some(100));
    assert_eq!(scheduler.effective_priority(&child_c), Some(100));
    assert_eq!(scheduler.phase(&child_c), Some(ThreadPhase::RunningTools));

    // Parent must be in a tool phase with the call id active.
    let blocked_parent = add_root(&mut scheduler, 3, 205, 100);
    let blocked_child = add_child(&mut scheduler, &blocked_parent, 206, None);
    assert_eq!(
        scheduler.begin_child_wait(&blocked_parent, &blocked_child, "call_x"),
        Err(SchedulerError::WaitParentNotInToolPhase {
            parent: blocked_parent.clone(),
        })
    );
    put_in_tools(&mut scheduler, &blocked_parent, 9, 10, &["call_ok"], 0);
    assert_eq!(
        scheduler.begin_child_wait(&blocked_parent, &blocked_child, "call_missing"),
        Err(SchedulerError::WaitCallNotActive {
            parent: blocked_parent.clone(),
            call_id: "call_missing".to_owned(),
        })
    );

    // Duplicate wait call id on the shared edge is rejected without changing it.
    let registration = scheduler
        .begin_child_wait(&blocked_parent, &blocked_child, "call_ok")
        .unwrap();
    assert!(registration.edge_created);
    assert_eq!(
        scheduler.begin_child_wait(&blocked_parent, &blocked_child, "call_ok"),
        Err(SchedulerError::WaitCallAlreadyRegistered {
            parent: blocked_parent.clone(),
            child: blocked_child.clone(),
            call_id: "call_ok".to_owned(),
        })
    );
    assert_eq!(
        scheduler.wait_call_ids(&blocked_parent, &blocked_child),
        Some(vec!["call_ok".to_owned()])
    );

    // Terminated child rejects wait registration and creates no edge; the
    // lifecycle cleanup also removed the existing edge.
    scheduler
        .apply_lifecycle(&blocked_child, LifecycleOperation::Terminate)
        .unwrap();
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(
        scheduler.begin_child_wait(&blocked_parent, &blocked_child, "call_other"),
        Err(SchedulerError::WaitChildNotActive {
            child: blocked_child.clone(),
            lifecycle: ThreadLifecycle::Terminated,
        })
    );
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.effective_priority(&blocked_child), Some(100));
}

// INV-SCHED-4 and INV-THREAD-5: shared wait edge references across concurrent
// wait calls, timeout/background only removing their own reference, parent
// waiting on multiple children, and edge removal only on last reference.
#[test]
fn inv_sched_4_inv_thread_5_shared_edges_timeout_background_and_multiple_children() {
    let mut scheduler = default_scheduler();
    let parent = add_root(&mut scheduler, 1, 300, 60);
    let child1 = add_child(&mut scheduler, &parent, 301, Some(150));
    let child2 = add_child(&mut scheduler, &parent, 302, Some(160));

    put_in_tools(
        &mut scheduler,
        &parent,
        1,
        2,
        &["bg_call", "wait_1", "wait_extra", "wait_2", "other_tool"],
        0,
    );
    put_in_tools(&mut scheduler, &child1, 3, 4, &["c1_tool"], 0);

    // Foreground wait call creates edge P->C1 and boosts C1 to parent eff 60.
    let reg = scheduler
        .begin_child_wait(&parent, &child1, "bg_call")
        .unwrap();
    assert!(reg.edge_created);
    assert_eq!(reg.child_effective_priority, 60);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.phase(&child1), Some(ThreadPhase::RunningTools));

    // Concurrent wait on the same child shares the edge and writes call refs.
    let shared = scheduler
        .begin_child_wait(&parent, &child1, "wait_1")
        .unwrap();
    assert!(!shared.edge_created);
    assert_eq!(
        shared.wait_call_ids,
        vec!["bg_call".to_owned(), "wait_1".to_owned()]
    );
    assert_eq!(scheduler.wait_edge_count(), 1);
    assert_eq!(
        scheduler.wait_call_ids(&parent, &child1),
        Some(vec!["bg_call".to_owned(), "wait_1".to_owned()])
    );

    // Parent may wait on multiple different children independently.
    scheduler
        .begin_child_wait(&parent, &child2, "wait_2")
        .unwrap();
    assert_eq!(scheduler.wait_edge_count(), 2);
    assert_eq!(
        scheduler.waiting_on(&parent),
        Some(vec![child1.clone(), child2.clone()])
    );
    assert_eq!(scheduler.waiters(&child1), Some(parent.clone()));
    assert_eq!(scheduler.waiters(&child2), Some(parent.clone()));
    assert_eq!(scheduler.effective_priority(&child2), Some(60));

    // Wait timeout removes only its own reference; child continues running.
    let timeout = scheduler
        .timeout_child_wait(&parent, &child1, "wait_1")
        .unwrap();
    assert_eq!(timeout.removed_call_ids, vec!["wait_1".to_owned()]);
    assert!(!timeout.edge_removed);
    assert_eq!(timeout.remaining_wait_call_ids, vec!["bg_call".to_owned()]);
    assert_eq!(scheduler.effective_priority(&child1), Some(60));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.phase(&child1), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.lifecycle(&child1), Some(ThreadLifecycle::Active));
    assert_eq!(scheduler.wait_edge_count(), 2);

    // A second wait call on child2; backgrounding one call only removes its ref.
    scheduler
        .begin_child_wait(&parent, &child2, "wait_extra")
        .unwrap();
    assert_eq!(
        scheduler.wait_call_ids(&parent, &child2),
        Some(vec!["wait_2".to_owned(), "wait_extra".to_owned()])
    );
    let background = scheduler
        .background_foreground_tool(&parent, "wait_2")
        .unwrap();
    assert_eq!(background.removed_call_ids, vec!["wait_2".to_owned()]);
    assert!(!background.edge_removed);
    assert_eq!(
        background.remaining_wait_call_ids,
        vec!["wait_extra".to_owned()]
    );
    assert_eq!(scheduler.effective_priority(&child2), Some(60));
    assert_eq!(scheduler.wait_edge_count(), 2);

    // Backgrounding the last call on child1 removes that edge and restores C1,
    // while child2's edge and inherited priority remain untouched.
    let background_last = scheduler
        .background_foreground_tool(&parent, "bg_call")
        .unwrap();
    assert_eq!(background_last.removed_call_ids, vec!["bg_call".to_owned()]);
    assert!(background_last.edge_removed);
    assert_eq!(scheduler.effective_priority(&child1), Some(150));
    assert_eq!(scheduler.effective_priority(&child2), Some(60));
    assert_eq!(scheduler.waiting_on(&parent), Some(vec![child2.clone()]));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.phase(&child2), Some(ThreadPhase::Blocked));
    assert_eq!(scheduler.wait_edge_count(), 1);

    // Removing the last reference on child2 deletes the edge; parent falls back
    // to RunningTools because its other tool call is still active.
    let last = scheduler
        .end_child_wait(&parent, &child2, "wait_extra")
        .unwrap();
    assert!(last.edge_removed);
    assert_eq!(scheduler.effective_priority(&child2), Some(160));
    assert_eq!(scheduler.waiting_on(&parent), Some(Vec::new()));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.wait_edge_count(), 0);

    // Backgrounding a foreground fake_shell-style call with no wait edge is a no-op.
    assert_eq!(
        scheduler
            .background_foreground_tool(&parent, "other_tool")
            .unwrap(),
        BackgroundOutcome::default()
    );

    // Finishing all tools returns the parent to Ready with its continuation turn.
    for call in ["bg_call", "wait_1", "wait_extra", "wait_2", "other_tool"] {
        let outcome = scheduler.finish_tool_call(&parent, call, 140).unwrap();
        assert!(outcome.tool_removed);
    }
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
}

// INV-SCHED-4 and INV-THREAD-5: child completion atomically ends all active
// waits on that child; multiple waits on one child all receive completion.
#[test]
fn inv_sched_4_inv_thread_5_child_completion_and_already_finished_waits() {
    let mut scheduler = default_scheduler();
    let parent = add_root(&mut scheduler, 1, 400, 80);
    let child1 = add_child(&mut scheduler, &parent, 401, Some(180));
    let child2 = add_child(&mut scheduler, &parent, 402, Some(190));

    put_in_tools(
        &mut scheduler,
        &parent,
        1,
        2,
        &["wait_a", "wait_b", "wait_a2"],
        0,
    );
    scheduler
        .begin_child_wait(&parent, &child1, "wait_a")
        .unwrap();
    scheduler
        .begin_child_wait(&parent, &child1, "wait_b")
        .unwrap();
    scheduler
        .begin_child_wait(&parent, &child2, "wait_a2")
        .unwrap();
    assert_eq!(scheduler.wait_edge_count(), 2);
    assert_eq!(scheduler.effective_priority(&child1), Some(80));
    assert_eq!(scheduler.effective_priority(&child2), Some(80));

    // Completing child1 removes all concurrent call refs on its edge in one command.
    let finish1 = scheduler.notify_child_turn_finished(&child1).unwrap();
    assert_eq!(
        finish1.removed_call_ids,
        vec!["wait_a".to_owned(), "wait_b".to_owned()]
    );
    assert!(finish1.edge_removed);
    assert_eq!(scheduler.effective_priority(&child1), Some(180));
    assert_eq!(scheduler.effective_priority(&child2), Some(80));
    assert_eq!(scheduler.waiting_on(&parent), Some(vec![child2.clone()]));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.wait_edge_count(), 1);

    // Child already finished before a new wait: reject, no edge, no boost.
    assert_eq!(
        scheduler.begin_child_wait(&parent, &child1, "wait_after_finish"),
        Err(SchedulerError::WaitChildAlreadyFinished {
            child: child1.clone(),
        })
    );
    assert_eq!(scheduler.wait_edge_count(), 1);
    assert_eq!(scheduler.effective_priority(&child1), Some(180));

    let finish2 = scheduler.notify_child_turn_finished(&child2).unwrap();
    assert_eq!(finish2.removed_call_ids, vec!["wait_a2".to_owned()]);
    assert!(finish2.edge_removed);
    assert_eq!(scheduler.effective_priority(&child2), Some(190));
    assert_eq!(scheduler.waiting_on(&parent), Some(Vec::new()));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));

    // Child turn finishing through normal model completion also atomically
    // ends the parent's wait edge and reports the ended call.
    let parent2 = add_root(&mut scheduler, 2, 410, 70);
    let child3 = add_child(&mut scheduler, &parent2, 411, Some(200));
    put_in_tools(&mut scheduler, &parent2, 3, 4, &["wait_c"], 0);
    scheduler
        .begin_child_wait(&parent2, &child3, "wait_c")
        .unwrap();
    assert_eq!(scheduler.effective_priority(&child3), Some(70));
    let dispatch = start_running(&mut scheduler, &child3, 7, 120);
    let completion =
        scheduler.complete_model_success(dispatch.request_id, ModelCompletion::Finished, 130);
    assert!(completion.applied);
    assert!(completion.released_slot);
    assert_eq!(
        completion.ended_wait_calls,
        vec![EndedWaitCall {
            parent: parent2.clone(),
            child: child3.clone(),
            call_id: "wait_c".to_owned(),
        }]
    );
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.effective_priority(&child3), Some(200));
    assert_eq!(scheduler.lifecycle(&child3), Some(ThreadLifecycle::Active));
    assert_eq!(scheduler.phase(&child3), Some(ThreadPhase::Blocked));
    // The parent's wait tool still needs its terminal finish report before the
    // continuation turn returns to Ready.
    assert_eq!(scheduler.phase(&parent2), Some(ThreadPhase::RunningTools));
    let finish_wait = scheduler.finish_tool_call(&parent2, "wait_c", 140).unwrap();
    assert!(finish_wait.tool_removed);
    assert!(finish_wait.continuation_ready);
    assert_eq!(scheduler.phase(&parent2), Some(ThreadPhase::Ready));
}

// INV-SCHED-3 and INV-SCHED-5: effective-priority ordering, FIFO by preserved
// wake sequence within equal priority, no aging, and no preemption.
#[test]
fn inv_sched_3_inv_sched_5_queue_order_fifo_and_no_preemption() {
    let mut scheduler = default_scheduler();
    let low = add_root(&mut scheduler, 1, 500, 200);
    let mid1 = add_root(&mut scheduler, 2, 501, 100);
    let high = add_root(&mut scheduler, 3, 502, 10);
    let mid2 = add_root(&mut scheduler, 4, 503, 100);
    let zero = add_root(&mut scheduler, 5, 504, 0);

    let wake_low = scheduler
        .enqueue_turn(&low, turn_req(1), 10)
        .unwrap()
        .wake_seq;
    let wake_mid1 = scheduler
        .enqueue_turn(&mid1, turn_req(2), 20)
        .unwrap()
        .wake_seq;
    let wake_high = scheduler
        .enqueue_turn(&high, turn_req(3), 30)
        .unwrap()
        .wake_seq;
    let wake_mid2 = scheduler
        .enqueue_turn(&mid2, turn_req(4), 40)
        .unwrap()
        .wake_seq;
    let wake_zero = scheduler
        .enqueue_turn(&zero, turn_req(5), 50)
        .unwrap()
        .wake_seq;
    assert!(
        wake_low < wake_mid1
            && wake_mid1 < wake_high
            && wake_high < wake_mid2
            && wake_mid2 < wake_zero
    );

    assert_eq!(
        scheduler.ready_order(),
        vec![
            zero.clone(),
            high.clone(),
            mid1.clone(),
            mid2.clone(),
            low.clone()
        ]
    );

    let dispatches = scheduler.dispatch_ready(60);
    let order: Vec<_> = dispatches.iter().map(|d| d.thread_id.clone()).collect();
    assert_eq!(order, vec![zero, high, mid1, mid2, low]);
    for dispatch in &dispatches {
        assert_eq!(dispatch.attempt, 1);
    }
    // Within equal priority, earlier wake sequence is dispatched first.
    let pos_mid1 = dispatches
        .iter()
        .position(|d| d.thread_id == thread_id(501))
        .unwrap();
    let pos_mid2 = dispatches
        .iter()
        .position(|d| d.thread_id == thread_id(503))
        .unwrap();
    assert!(pos_mid1 < pos_mid2);
    assert_eq!(dispatches[0].wake_seq, wake_zero);
    // Unbounded global limit sets used count to all in-flight requests.
    let metrics = scheduler.metrics_snapshot(60);
    assert_eq!(metrics.slots.global.used, 5);
    assert_eq!(metrics.slots.global.limit, 0);
    assert_eq!(metrics.threads.running_model, 5);
    assert!(scheduler.dispatch_ready(60).is_empty());

    // No preemption: global limit 1; low-priority request holds the slot, a
    // higher-priority arrival stays QueuedForSlot until actual release.
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let mut limited = scheduler_with(config);
    let running_low = add_root(&mut limited, 10, 510, 200);
    let waiting_high = add_root(&mut limited, 11, 511, 10);
    limited.enqueue_turn(&running_low, turn_req(10), 0).unwrap();
    let first = limited.dispatch_ready(0);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].thread_id, running_low);
    limited
        .enqueue_turn(&waiting_high, turn_req(11), 10)
        .unwrap();
    assert_eq!(limited.ready_order(), vec![waiting_high.clone()]);
    assert_eq!(limited.phase(&running_low), Some(ThreadPhase::RunningModel));
    assert_eq!(limited.phase(&waiting_high), Some(ThreadPhase::Ready));
    assert!(limited.dispatch_ready(20).is_empty());
    assert_eq!(
        limited.phase(&waiting_high),
        Some(ThreadPhase::QueuedForSlot)
    );
    assert_eq!(limited.phase(&running_low), Some(ThreadPhase::RunningModel));

    // Priority changes while RunningModel do not preempt but update the record.
    limited.set_base_priority(&running_low, 250).unwrap();
    assert_eq!(
        limited
            .running_request(first[0].request_id)
            .unwrap()
            .effective_priority,
        250
    );
    assert_eq!(limited.phase(&running_low), Some(ThreadPhase::RunningModel));
    assert_eq!(limited.metrics_snapshot(30).slots.global.used, 1);

    let completed =
        limited.complete_model_success(first[0].request_id, ModelCompletion::Finished, 40);
    assert!(completed.released_slot);
    let second = limited.dispatch_ready(40);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].thread_id, waiting_high);
    assert_eq!(limited.metrics_snapshot(40).slots.global.used, 1);

    // Release idempotence: duplicate release and late completion are no-ops and
    // do not decrement another request's held permit.
    assert!(!limited.release_model_slot(first[0].request_id).released);
    let late = limited.complete_model_success(first[0].request_id, ModelCompletion::Finished, 50);
    assert!(!late.released_slot);
    assert_eq!(limited.metrics_snapshot(50).slots.global.used, 1);
    let fatal = limited.complete_model_fatal_failure(second[0].request_id);
    assert!(fatal.released_slot);
    assert!(fatal.applied);
    assert_eq!(limited.metrics_snapshot(50).slots.global.used, 0);
    assert_eq!(limited.phase(&waiting_high), Some(ThreadPhase::Blocked));
    assert!(
        !limited
            .complete_model_fatal_failure(second[0].request_id)
            .released_slot
    );
}

// A tiny extension helper for the no-preemption test to avoid relying on an
// unexposed outcome spelling: fatal completion is tested directly below.
// (The test above uses complete_model_fatal_failure instead where needed.)

// INV-SCHED-1: atomic global + matched model-pool permits, no oversell, zero
// means unlimited, ordered first-match pool rules, and release idempotence.
#[test]
fn inv_sched_1_slot_atomic_pool_limits_first_match_and_zero_unlimited() {
    let config = SchedulerConfig {
        max_concurrent_requests: 2,
        max_queued_turns: 100,
        model_pools: vec![
            ModelPoolConfig::new("mock", "mock", "*", 1),
            ModelPoolConfig::new("opus", "opus", "gpt-*", 0),
            ModelPoolConfig::new("foo", "foo*", "bar", 1),
        ],
        retry: RetryPolicy::default(),
    };
    let mut scheduler = scheduler_with(config.clone());
    assert_eq!(scheduler.config(), &config);

    let a = thread_id(600);
    let b = thread_id(601);
    let c = thread_id(602);
    let d = thread_id(603);
    let e = thread_id(604);
    let f = thread_id(605);
    scheduler.register_bot(bot_id(1), 128).unwrap();
    for thread in [&a, &b, &c, &d, &e, &f] {
        scheduler
            .register_root_thread(thread.clone(), &bot_id(1))
            .unwrap();
    }

    for (thread, request) in [
        (&a, turn_req_for(1, "mock", "m")),
        (&b, turn_req_for(2, "mock", "x")),
        (&c, turn_req_for(3, "opus", "gpt-4")),
        (&d, turn_req_for(4, "other", "z")),
        (&e, turn_req_for(5, "foo1", "bar")),
        (&f, turn_req_for(6, "foo9", "bar")),
    ] {
        scheduler.enqueue_turn(thread, request, 0).unwrap();
    }

    let first = scheduler.dispatch_ready(0);
    let first_ids: Vec<_> = first.iter().map(|d| d.thread_id.clone()).collect();
    // A (mock pool limit 1) and C (opus pool unlimited) consume the two global permits.
    // B is skipped because its matched mock pool is full; no oversell.
    assert_eq!(first_ids, vec![a.clone(), c.clone()]);
    assert_eq!(first[0].pool_name.as_deref(), Some("mock"));
    assert_eq!(first[1].pool_name.as_deref(), Some("opus"));
    let metrics = scheduler.metrics_snapshot(0);
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.global.limit, 2);
    assert_eq!(metrics.slots.pools.len(), 3);
    assert_eq!(metrics.slots.pools[0].name, "mock");
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[0].limit, 1);
    assert_eq!(metrics.slots.pools[1].name, "opus");
    assert_eq!(metrics.slots.pools[1].used, 1);
    assert_eq!(metrics.slots.pools[1].limit, 0);
    assert_eq!(metrics.slots.pools[2].name, "foo");
    assert_eq!(metrics.slots.pools[2].used, 0);
    assert_eq!(
        scheduler.queued_for_slot_order(),
        vec![b.clone(), d.clone(), e.clone(), f.clone()]
    );

    // Release A; B takes the freed global + mock permits while C still holds one.
    scheduler.complete_model_success(first[0].request_id, ModelCompletion::Finished, 1);
    let second = scheduler.dispatch_ready(1);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].thread_id, b);
    assert_eq!(second[0].pool_name.as_deref(), Some("mock"));
    assert_eq!(scheduler.metrics_snapshot(1).slots.global.used, 2);

    // Release C; D (unmatched) gets the global permit.
    scheduler.complete_model_success(first[1].request_id, ModelCompletion::Finished, 2);
    let third = scheduler.dispatch_ready(2);
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].thread_id, d);
    assert_eq!(third[0].pool_name, None);

    // Release B; E gets global + foo pool; F cannot because foo pool is full.
    scheduler.complete_model_success(second[0].request_id, ModelCompletion::Finished, 3);
    let fourth = scheduler.dispatch_ready(3);
    assert_eq!(fourth.len(), 1);
    assert_eq!(fourth[0].thread_id, e);
    assert_eq!(fourth[0].pool_name.as_deref(), Some("foo"));

    scheduler.complete_model_success(third[0].request_id, ModelCompletion::Finished, 4);
    assert!(scheduler.dispatch_ready(4).is_empty());
    assert_eq!(scheduler.metrics_snapshot(4).slots.global.used, 1);
    assert_eq!(scheduler.metrics_snapshot(4).slots.pools[2].used, 1);

    // Release E; F now acquires the free global permit and the freed foo permit.
    scheduler.complete_model_success(fourth[0].request_id, ModelCompletion::Finished, 5);
    let fifth = scheduler.dispatch_ready(5);
    assert_eq!(fifth.len(), 1);
    assert_eq!(fifth[0].thread_id, f);
    assert_eq!(scheduler.metrics_snapshot(5).slots.global.used, 1);
    assert_eq!(scheduler.metrics_snapshot(5).slots.pools[2].used, 1);

    // Release is idempotent and never underflows on repeated calls.
    assert!(scheduler.release_model_slot(fifth[0].request_id).released);
    assert!(!scheduler.release_model_slot(fifth[0].request_id).released);
    assert_eq!(scheduler.metrics_snapshot(6).slots.global.used, 0);
    assert_eq!(scheduler.metrics_snapshot(6).slots.pools[2].used, 0);
    assert!(!scheduler.release_model_slot(fourth[0].request_id).released);

    // First-match ordering: a later exact pool is not consulted when an earlier
    // wildcard pool matches; the request uses only the first pool's limit.
    let first_match_config = SchedulerConfig {
        max_concurrent_requests: 0,
        model_pools: vec![
            ModelPoolConfig::new("wild", "mock*", "*", 1),
            ModelPoolConfig::new("exact", "mock", "x", 5),
            ModelPoolConfig::new("middle", "a*c", "gpt-*", 0),
        ],
        ..SchedulerConfig::default()
    };
    let mut first_match = scheduler_with(first_match_config);
    first_match.register_bot(bot_id(2), 128).unwrap();
    let m1 = thread_id(610);
    let m2 = thread_id(611);
    let m3 = thread_id(612);
    first_match
        .register_root_thread(m1.clone(), &bot_id(2))
        .unwrap();
    first_match
        .register_root_thread(m2.clone(), &bot_id(2))
        .unwrap();
    first_match
        .register_root_thread(m3.clone(), &bot_id(2))
        .unwrap();
    first_match
        .enqueue_turn(&m1, turn_req_for(10, "mock", "x"), 0)
        .unwrap();
    first_match
        .enqueue_turn(&m2, turn_req_for(11, "mock", "x"), 0)
        .unwrap();
    first_match
        .enqueue_turn(&m3, turn_req_for(12, "abc", "gpt-4"), 0)
        .unwrap();
    let matched = first_match.dispatch_ready(0);
    assert_eq!(matched.len(), 2);
    assert_eq!(matched[0].thread_id, m1);
    assert_eq!(matched[0].pool_name.as_deref(), Some("wild"));
    assert_eq!(matched[1].thread_id, m3);
    assert_eq!(matched[1].pool_name.as_deref(), Some("middle"));
    assert_eq!(first_match.phase(&m2), Some(ThreadPhase::QueuedForSlot));
    assert_eq!(first_match.metrics_snapshot(0).slots.pools[0].used, 1);
    assert_eq!(first_match.metrics_snapshot(0).slots.pools[1].used, 0);

    // Global unlimited (0) permits arbitrarily many concurrent requests.
    let mut unlimited = scheduler_with(SchedulerConfig::default());
    unlimited.register_bot(bot_id(3), 128).unwrap();
    for n in 0..4 {
        let thread = thread_id(620 + n);
        unlimited
            .register_root_thread(thread.clone(), &bot_id(3))
            .unwrap();
        unlimited
            .enqueue_turn(&thread, turn_req(20 + n), 0)
            .unwrap();
    }
    assert_eq!(unlimited.dispatch_ready(0).len(), 4);
    let metrics = unlimited.metrics_snapshot(0);
    assert_eq!(metrics.slots.global.used, 4);
    assert_eq!(metrics.slots.global.limit, 0);
}

// INV-SCHED-1 and INV-SCHED-3: dispatch scans queued candidates in
// (effective_priority, wake_seq) order and skips a candidate whose matched model
// pool is full; a lower-priority candidate with a free pool/global permit may run
// first, the blocked candidate keeps its queue position and wake/priority, remains
// ahead of later candidates for the same pool, and is dispatched once its pool
// releases. Same-pool order is never bypassed and global+pool permits never oversell.
#[test]
fn inv_sched_1_inv_sched_3_pool_full_candidate_skip_preserves_order_without_oversell() {
    let config = SchedulerConfig {
        max_concurrent_requests: 3,
        max_queued_turns: 16,
        model_pools: vec![
            ModelPoolConfig::new("p1", "driver-a", "model-a", 1),
            ModelPoolConfig::new("p2", "driver-b", "model-b", 1),
        ],
        ..SchedulerConfig::default()
    };
    let mut scheduler = scheduler_with(config);

    // Occupier holds the only p1 permit (and one global permit).
    let occupier = add_root(&mut scheduler, 1, 2200, 5);
    let a = add_root(&mut scheduler, 2, 2201, 10);
    let b = add_root(&mut scheduler, 3, 2202, 100);
    let c = add_root(&mut scheduler, 4, 2203, 100);
    let a_later_same_pool = add_root(&mut scheduler, 5, 2204, 120);
    let p1_occupier = turn_req_for(3001, "driver-a", "model-a");
    let p1_a = turn_req_for(3000, "driver-a", "model-a");
    let p2_b = turn_req_for(3002, "driver-b", "model-b");
    let p2_c = turn_req_for(3003, "driver-b", "model-b");
    let p1_later = turn_req_for(3004, "driver-a", "model-a");

    scheduler.enqueue_turn(&occupier, p1_occupier, 0).unwrap();
    let occupier_dispatch = scheduler.dispatch_ready(0).pop().unwrap();
    assert_eq!(occupier_dispatch.thread_id, occupier);
    assert_eq!(occupier_dispatch.pool_name.as_deref(), Some("p1"));
    assert_eq!(scheduler.metrics_snapshot(0).slots.global.used, 1);
    assert_eq!(scheduler.metrics_snapshot(0).slots.pools[0].used, 1);

    // Enqueue order gives A the earliest wake, B/C equal priority and later
    // wakes, and A_later a lower priority for the same p1 pool.
    let wake_a = scheduler.enqueue_turn(&a, p1_a, 10).unwrap().wake_seq;
    let wake_b = scheduler.enqueue_turn(&b, p2_b, 20).unwrap().wake_seq;
    let wake_c = scheduler.enqueue_turn(&c, p2_c, 30).unwrap().wake_seq;
    let wake_a2 = scheduler
        .enqueue_turn(&a_later_same_pool, p1_later, 40)
        .unwrap()
        .wake_seq;
    assert!(wake_a < wake_b && wake_b < wake_c && wake_c < wake_a2);
    assert_eq!(
        scheduler.ready_order(),
        vec![a.clone(), b.clone(), c.clone(), a_later_same_pool.clone()]
    );

    // Global permits are available (used 1 of 3), but A's matched p1 pool is
    // full. The scan skips A, grants B (p2), and skips C (p2 now full) and
    // A_later (p1 full). A remains first in queue with priority/wake unchanged.
    let first = scheduler.dispatch_ready(100);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].thread_id, b);
    assert_eq!(first[0].pool_name.as_deref(), Some("p2"));
    assert_eq!(first[0].wake_seq, wake_b);
    let b_request = first[0].request_id;
    assert_eq!(scheduler.phase(&a), Some(ThreadPhase::QueuedForSlot));
    assert_eq!(scheduler.phase(&b), Some(ThreadPhase::RunningModel));
    assert_eq!(scheduler.phase(&c), Some(ThreadPhase::QueuedForSlot));
    assert_eq!(
        scheduler.phase(&a_later_same_pool),
        Some(ThreadPhase::QueuedForSlot)
    );
    assert_eq!(
        scheduler.queued_for_slot_order(),
        vec![a.clone(), c.clone(), a_later_same_pool.clone()]
    );
    assert_eq!(scheduler.effective_priority(&a), Some(10));
    let metrics = scheduler.metrics_snapshot(100);
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[0].limit, 1);
    assert_eq!(metrics.slots.pools[1].used, 1);
    assert_eq!(metrics.slots.pools[1].limit, 1);

    // Release the p1 occupier: A is now feasible and is dispatched before the
    // later same-pool candidate; C stays blocked by the still-full p2 pool.
    scheduler.complete_model_success(occupier_dispatch.request_id, ModelCompletion::Finished, 110);
    let second = scheduler.dispatch_ready(120);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].thread_id, a);
    assert_eq!(second[0].pool_name.as_deref(), Some("p1"));
    assert_eq!(second[0].wake_seq, wake_a);
    let a_request = second[0].request_id;
    assert_eq!(scheduler.phase(&a), Some(ThreadPhase::RunningModel));
    assert_eq!(
        scheduler.queued_for_slot_order(),
        vec![c.clone(), a_later_same_pool.clone()]
    );
    let metrics = scheduler.metrics_snapshot(120);
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[1].used, 1);

    // Release B: C's p2 pool becomes free and C dispatches; A_later still waits
    // for p1 held by A (same-pool order is preserved).
    scheduler.complete_model_success(b_request, ModelCompletion::Finished, 125);
    let third = scheduler.dispatch_ready(130);
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].thread_id, c);
    assert_eq!(third[0].pool_name.as_deref(), Some("p2"));
    assert_eq!(third[0].wake_seq, wake_c);
    let c_request = third[0].request_id;
    assert_eq!(
        scheduler.queued_for_slot_order(),
        vec![a_later_same_pool.clone()]
    );
    let metrics = scheduler.metrics_snapshot(130);
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[1].used, 1);

    // Release A: p1 is free and A_later (the next same-pool candidate) gets it
    // only after A has been dispatched, preserving same-pool order.
    scheduler.complete_model_success(a_request, ModelCompletion::Finished, 135);
    let fourth = scheduler.dispatch_ready(140);
    assert_eq!(fourth.len(), 1);
    assert_eq!(fourth[0].thread_id, a_later_same_pool);
    assert_eq!(fourth[0].pool_name.as_deref(), Some("p1"));
    assert_eq!(fourth[0].wake_seq, wake_a2);
    let a2_request = fourth[0].request_id;
    assert!(scheduler.queued_for_slot_order().is_empty());
    let metrics = scheduler.metrics_snapshot(140);
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[1].used, 1);

    // Release remaining requests: no leaked permits and no oversell.
    scheduler.complete_model_success(c_request, ModelCompletion::Finished, 150);
    scheduler.complete_model_success(a2_request, ModelCompletion::Finished, 160);
    let metrics = scheduler.metrics_snapshot(160);
    assert_eq!(metrics.slots.global.used, 0);
    assert_eq!(metrics.slots.pools[0].used, 0);
    assert_eq!(metrics.slots.pools[1].used, 0);

    // No candidate can acquire global + matched pool even though a global permit
    // remains free: both pools are full, so dispatch returns no directive and
    // candidates retain their exact queue order. An unmatched candidate only
    // needs global and may still pass the blocked higher-priority pool candidates.
    let mut blocked = scheduler_with(SchedulerConfig {
        max_concurrent_requests: 3,
        max_queued_turns: 16,
        model_pools: vec![
            ModelPoolConfig::new("p1", "d1", "m1", 1),
            ModelPoolConfig::new("p2", "d2", "m2", 1),
        ],
        ..SchedulerConfig::default()
    });
    let o1 = add_root(&mut blocked, 10, 2210, 5);
    let o2 = add_root(&mut blocked, 11, 2211, 5);
    let k1 = add_root(&mut blocked, 12, 2212, 10);
    let k2 = add_root(&mut blocked, 13, 2213, 20);
    let unmatched = add_root(&mut blocked, 14, 2214, 30);
    blocked
        .enqueue_turn(&o1, turn_req_for(3100, "d1", "m1"), 0)
        .unwrap();
    blocked
        .enqueue_turn(&o2, turn_req_for(3101, "d2", "m2"), 0)
        .unwrap();
    let occupied = blocked.dispatch_ready(0);
    assert_eq!(occupied.len(), 2);
    let o1_request = occupied
        .iter()
        .find(|dispatch| dispatch.thread_id == o1)
        .unwrap()
        .request_id;
    let o2_request = occupied
        .iter()
        .find(|dispatch| dispatch.thread_id == o2)
        .unwrap()
        .request_id;
    blocked
        .enqueue_turn(&k1, turn_req_for(3102, "d1", "m1"), 10)
        .unwrap();
    blocked
        .enqueue_turn(&k2, turn_req_for(3103, "d2", "m2"), 20)
        .unwrap();
    assert!(blocked.dispatch_ready(20).is_empty());
    assert_eq!(
        blocked.queued_for_slot_order(),
        vec![k1.clone(), k2.clone()]
    );
    let metrics = blocked.metrics_snapshot(20);
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.global.limit, 3);
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[1].used, 1);

    blocked
        .enqueue_turn(&unmatched, turn_req_for(3104, "other", "model"), 25)
        .unwrap();
    let unmatched_dispatch = blocked.dispatch_ready(30);
    assert_eq!(unmatched_dispatch.len(), 1);
    assert_eq!(unmatched_dispatch[0].thread_id, unmatched);
    assert_eq!(unmatched_dispatch[0].pool_name, None);
    assert_eq!(
        blocked.queued_for_slot_order(),
        vec![k1.clone(), k2.clone()]
    );
    assert_eq!(blocked.metrics_snapshot(30).slots.global.used, 3);

    // Release unmatched: global permit returns, but both matched pools stay full.
    blocked.complete_model_success(
        unmatched_dispatch[0].request_id,
        ModelCompletion::Finished,
        35,
    );
    assert!(blocked.dispatch_ready(40).is_empty());
    assert_eq!(
        blocked.queued_for_slot_order(),
        vec![k1.clone(), k2.clone()]
    );

    // Releasing p1 dispatches k1 (not k2, whose p2 is still full); releasing p2
    // then dispatches k2 in same-pool/priority queue order.
    blocked.complete_model_success(o1_request, ModelCompletion::Finished, 50);
    let k1_dispatch = blocked.dispatch_ready(55);
    assert_eq!(k1_dispatch.len(), 1);
    assert_eq!(k1_dispatch[0].thread_id, k1);
    assert_eq!(k1_dispatch[0].pool_name.as_deref(), Some("p1"));
    assert_eq!(blocked.queued_for_slot_order(), vec![k2.clone()]);

    blocked.complete_model_success(o2_request, ModelCompletion::Finished, 60);
    let k2_dispatch = blocked.dispatch_ready(65);
    assert_eq!(k2_dispatch.len(), 1);
    assert_eq!(k2_dispatch[0].thread_id, k2);
    assert_eq!(k2_dispatch[0].pool_name.as_deref(), Some("p2"));
    assert!(blocked.queued_for_slot_order().is_empty());
    assert_eq!(blocked.metrics_snapshot(65).slots.global.used, 2);
}

// INV-SCHED-2: RunningTools, WaitingChild, RetryWait and background jobs never
// occupy model slots; only model requests hold global/pool permits.
#[test]
fn inv_sched_2_tools_waiting_child_retry_and_jobs_do_not_hold_slots() {
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let mut scheduler = scheduler_with(config);
    let a = add_root(&mut scheduler, 1, 700, 128);
    let b = add_root(&mut scheduler, 2, 701, 128);
    let d = add_root(&mut scheduler, 3, 702, 128);
    let e = add_root(&mut scheduler, 4, 703, 128);
    let c = add_child(&mut scheduler, &b, 704, Some(200));

    // A gets a slot, then moves to RunningTools and releases the slot.
    let dispatch_a = start_running(&mut scheduler, &a, 1, 0);
    assert_eq!(scheduler.metrics_snapshot(0).slots.global.used, 1);
    scheduler.complete_model_success(
        dispatch_a.request_id,
        ModelCompletion::ToolCalls {
            continuation: turn_req(2),
            tool_calls: vec!["call_a".to_owned()],
        },
        10,
    );
    assert_eq!(scheduler.phase(&a), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.metrics_snapshot(10).slots.global.used, 0);

    // B can use the slot while A is RunningTools.
    let dispatch_b = start_running(&mut scheduler, &b, 3, 20);
    assert_eq!(scheduler.metrics_snapshot(20).slots.global.used, 1);
    scheduler.complete_model_success(
        dispatch_b.request_id,
        ModelCompletion::ToolCalls {
            continuation: turn_req(4),
            tool_calls: vec!["wait_call".to_owned()],
        },
        30,
    );
    assert_eq!(scheduler.metrics_snapshot(30).slots.global.used, 0);

    // B waits on child C => WaitingChild without holding a slot.
    scheduler.begin_child_wait(&b, &c, "wait_call").unwrap();
    assert_eq!(scheduler.phase(&b), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.effective_priority(&c), Some(128));
    assert_eq!(scheduler.metrics_snapshot(30).slots.global.used, 0);
    assert_eq!(scheduler.metrics_snapshot(30).threads.waiting_child, 1);

    // D can use the model slot while B is WaitingChild and A is RunningTools.
    let dispatch_d = start_running(&mut scheduler, &d, 5, 40);
    assert_eq!(scheduler.metrics_snapshot(40).slots.global.used, 1);
    let metrics = scheduler.metrics_snapshot(40);
    assert_eq!(metrics.threads.running_model, 1);
    assert_eq!(metrics.threads.running_tools, 1);
    assert_eq!(metrics.threads.waiting_child, 1);
    assert_eq!(metrics.queues.waiting_child, 1);

    // D fails retryably => RetryWait releases the slot and does not hold one.
    let retry = scheduler.report_model_retryable_failure(
        dispatch_d.request_id,
        retry_report("temp", "retry later"),
        50,
    );
    assert!(matches!(
        retry,
        RetryFailureOutcome::Scheduled {
            released_slot: true,
            ..
        }
    ));
    assert_eq!(scheduler.phase(&d), Some(ThreadPhase::RetryWait));
    assert_eq!(scheduler.metrics_snapshot(50).slots.global.used, 0);
    assert_eq!(scheduler.metrics_snapshot(50).queues.retry_wait, 1);

    // E can acquire the slot while D is RetryWait, B WaitingChild, A RunningTools.
    let dispatch_e = start_running(&mut scheduler, &e, 6, 60);
    assert_eq!(scheduler.metrics_snapshot(60).slots.global.used, 1);
    let metrics = scheduler.metrics_snapshot(60);
    assert_eq!(metrics.threads.running_model, 1);
    assert_eq!(metrics.threads.running_tools, 1);
    assert_eq!(metrics.threads.waiting_child, 1);
    assert_eq!(metrics.queues.retry_wait, 1);

    // Kernel-reported background jobs do not affect model slots.
    scheduler.report_job_counts(3, 2);
    let metrics = scheduler.metrics_snapshot(60);
    assert_eq!(metrics.jobs.running, 3);
    assert_eq!(metrics.jobs.backgrounded, 2);
    assert_eq!(metrics.slots.global.used, 1);

    // Waiting on a non-child job (like fake_shell) cannot create a child edge
    // and remains RunningTools.
    scheduler.complete_model_success(
        dispatch_e.request_id,
        ModelCompletion::ToolCalls {
            continuation: turn_req(7),
            tool_calls: vec!["wait_shell".to_owned()],
        },
        70,
    );
    assert_eq!(scheduler.phase(&e), Some(ThreadPhase::RunningTools));
    // The only edge remains B->C from earlier; wait_shell created no child edge.
    assert_eq!(scheduler.wait_edge_count(), 1);
    assert_eq!(scheduler.waiters(&c), Some(b.clone()));
    assert_eq!(scheduler.metrics_snapshot(70).slots.global.used, 0);
}

// Deterministic backoff formula, RetryWait ordering/promotion, preserved wake
// seq, unbounded retry queue, and exhaustion limits.
#[test]
fn retry_wait_queue_backoff_determinism_ordering_exhaustion_and_metrics() {
    let policy = RetryPolicy {
        max_retry_attempts: -1,
        max_timeout_retries: -1,
        initial_delay_ms: 1000,
        backoff_multiplier: 2,
        max_delay_ms: 5000,
        jitter_fraction: 0.0,
        retry_after_max_ms: 30000,
    };
    let mut scheduler = scheduler_with(SchedulerConfig {
        retry: policy.clone(),
        ..SchedulerConfig::default()
    });
    let t = add_root(&mut scheduler, 1, 800, 50);
    let enqueued = scheduler.enqueue_turn(&t, turn_req(1), 0).unwrap();
    let wake = enqueued.wake_seq;
    let dispatch = scheduler.dispatch_ready(0).pop().unwrap();

    // attempt 1 base delay 1000.
    let first = scheduler.report_model_retryable_failure(
        dispatch.request_id,
        retry_report("e1", "first error"),
        100,
    );
    assert_eq!(
        first,
        RetryFailureOutcome::Scheduled {
            released_slot: true,
            next_attempt_at_ms: 1100,
            attempt_count: 1,
        }
    );
    let info = scheduler.retry_wait_info(&t).unwrap();
    assert_eq!(info.turn_id, turn_id(1));
    assert_eq!(info.wake_seq, wake);
    assert_eq!(info.attempt_count, 1);
    assert_eq!(info.timeout_attempt_count, 0);
    assert_eq!(info.next_attempt_at_ms, 1100);
    assert_eq!(info.last_error.agos_code, "e1");
    assert_eq!(scheduler.next_retry_deadline_ms(), Some(1100));
    assert_eq!(scheduler.retry_wait_order(), vec![t.clone()]);
    assert_eq!(scheduler.metrics_snapshot(100).retry_count, 1);
    assert_eq!(scheduler.metrics_snapshot(100).slots.global.used, 0);

    // Not yet due at 1099; due exactly at 1100 preserves original wake seq.
    assert!(scheduler.tick(1099).promoted.is_empty());
    assert_eq!(scheduler.phase(&t), Some(ThreadPhase::RetryWait));
    let ticked = scheduler.tick(1100);
    assert_eq!(ticked.promoted, vec![t.clone()]);
    assert_eq!(scheduler.phase(&t), Some(ThreadPhase::Ready));
    assert_eq!(
        scheduler.retry_wait_order(),
        Vec::<agos_domain::ThreadId>::new()
    );
    assert_eq!(scheduler.retry_wait_info(&t), None);

    // Wait time starts when promoted back to Ready at 1100.
    let snapshot = scheduler.metrics_snapshot(1150);
    assert_eq!(snapshot.wait_ms.current_max, 50);

    // attempt 2: base 2000, retry_after 2000 => next 3200 at now 1200.
    let dispatch2 = scheduler.dispatch_ready(1200).pop().unwrap();
    assert_eq!(dispatch2.attempt, 2);
    assert_eq!(dispatch2.wake_seq, wake);
    let second = scheduler.report_model_retryable_failure(
        dispatch2.request_id,
        RetryFailureReport {
            error: RetryErrorInfo {
                agos_code: "e2".to_owned(),
                message: "second error".to_owned(),
            },
            retry_after_ms: Some(2000),
            is_timeout: false,
        },
        1200,
    );
    assert_eq!(
        second,
        RetryFailureOutcome::Scheduled {
            released_slot: true,
            next_attempt_at_ms: 3200,
            attempt_count: 2,
        }
    );
    let info = scheduler.retry_wait_info(&t).unwrap();
    assert_eq!(info.attempt_count, 2);
    assert_eq!(info.last_error.agos_code, "e2");
    assert_eq!(info.last_error.message, "second error");

    // attempt 3: base 4000 capped retry_after to 30000 at now 3200.
    scheduler.tick(3200);
    let dispatch3 = scheduler.dispatch_ready(3200).pop().unwrap();
    assert_eq!(dispatch3.attempt, 3);
    let third = scheduler.report_model_retryable_failure(
        dispatch3.request_id,
        RetryFailureReport {
            error: RetryErrorInfo {
                agos_code: "e3".to_owned(),
                message: "third error".to_owned(),
            },
            retry_after_ms: Some(100_000),
            is_timeout: false,
        },
        3200,
    );
    assert_eq!(
        third,
        RetryFailureOutcome::Scheduled {
            released_slot: true,
            next_attempt_at_ms: 33200,
            attempt_count: 3,
        }
    );
    assert_eq!(scheduler.metrics_snapshot(3200).retry_count, 3);

    // Deterministic jitter: same inputs yield same deadline and stay in the
    // configured ±20% band; no random source is used.
    let jitter_policy = RetryPolicy {
        initial_delay_ms: 2000,
        jitter_fraction: 0.2,
        ..RetryPolicy::default()
    };
    let mut expected = None;
    for _ in 0..2 {
        let mut s = scheduler_with(SchedulerConfig {
            retry: jitter_policy.clone(),
            ..SchedulerConfig::default()
        });
        let root = add_root(&mut s, 2, 801, 128);
        let d = start_running(&mut s, &root, 2, 0);
        let outcome =
            s.report_model_retryable_failure(d.request_id, retry_report("temp", "jitter"), 0);
        let RetryFailureOutcome::Scheduled {
            next_attempt_at_ms, ..
        } = outcome
        else {
            panic!("expected scheduled retry");
        };
        assert!((1600..=2400).contains(&next_attempt_at_ms));
        if let Some(previous) = expected {
            assert_eq!(previous, next_attempt_at_ms);
        }
        expected = Some(next_attempt_at_ms);
    }
    let mut different = scheduler_with(SchedulerConfig {
        retry: jitter_policy.clone(),
        ..SchedulerConfig::default()
    });
    let root2 = add_root(&mut different, 3, 802, 128);
    let d = start_running(&mut different, &root2, 999, 0);
    let outcome =
        different.report_model_retryable_failure(d.request_id, retry_report("temp", "jitter"), 0);
    let RetryFailureOutcome::Scheduled {
        next_attempt_at_ms, ..
    } = outcome
    else {
        panic!("expected scheduled retry");
    };
    assert!((1600..=2400).contains(&next_attempt_at_ms));

    // Exhaustion: max_retry_attempts=2 allows two retries then ends the turn.
    let mut exhausted = scheduler_with(SchedulerConfig {
        retry: RetryPolicy {
            max_retry_attempts: 2,
            initial_delay_ms: 10,
            jitter_fraction: 0.0,
            ..RetryPolicy::default()
        },
        ..SchedulerConfig::default()
    });
    let root = add_root(&mut exhausted, 4, 810, 128);
    exhausted.enqueue_turn(&root, turn_req(11), 0).unwrap();
    let mut dispatch = exhausted.dispatch_ready(0).pop().unwrap();
    let mut now = 0_u64;
    for expected_attempt in 1..=2 {
        let outcome = exhausted.report_model_retryable_failure(
            dispatch.request_id,
            retry_report("temp", "retry"),
            now,
        );
        let next_attempt_at = match outcome {
            RetryFailureOutcome::Scheduled {
                attempt_count,
                next_attempt_at_ms,
                ..
            } => {
                assert_eq!(attempt_count, expected_attempt);
                next_attempt_at_ms
            }
            other => panic!("expected retry scheduled, got {other:?}"),
        };
        now = next_attempt_at;
        let promoted = exhausted.tick(now);
        assert_eq!(promoted.promoted, vec![root.clone()]);
        dispatch = exhausted.dispatch_ready(now).pop().unwrap();
        assert_eq!(dispatch.attempt, expected_attempt + 1);
    }
    let outcome = exhausted.report_model_retryable_failure(
        dispatch.request_id,
        retry_report("fatal", "still failing"),
        now,
    );
    match outcome {
        RetryFailureOutcome::Exhausted {
            released_slot,
            attempt_count,
            last_error,
            ended_wait_calls,
        } => {
            assert!(released_slot);
            assert_eq!(attempt_count, 3);
            assert_eq!(last_error.agos_code, "fatal");
            assert!(ended_wait_calls.is_empty());
        }
        other => panic!("expected exhausted, got {other:?}"),
    }
    assert_eq!(exhausted.phase(&root), Some(ThreadPhase::Blocked));
    assert_eq!(exhausted.metrics_snapshot(50).retry_count, 2);
    assert!(exhausted.retry_wait_order().is_empty());

    // max_retry_attempts=0 never retries; max_timeout_retries only limits timeouts.
    let mut no_retry = scheduler_with(SchedulerConfig {
        retry: RetryPolicy {
            max_retry_attempts: 0,
            jitter_fraction: 0.0,
            ..RetryPolicy::default()
        },
        ..SchedulerConfig::default()
    });
    let root = add_root(&mut no_retry, 5, 820, 128);
    let d = start_running(&mut no_retry, &root, 20, 0);
    let outcome =
        no_retry.report_model_retryable_failure(d.request_id, retry_report("temp", "no retry"), 0);
    assert!(matches!(outcome, RetryFailureOutcome::Exhausted { .. }));
    assert_eq!(no_retry.metrics_snapshot(0).retry_count, 0);

    let mut timeout_limit = scheduler_with(SchedulerConfig {
        retry: RetryPolicy {
            max_timeout_retries: 1,
            initial_delay_ms: 10,
            jitter_fraction: 0.0,
            ..RetryPolicy::default()
        },
        ..SchedulerConfig::default()
    });
    let root = add_root(&mut timeout_limit, 6, 830, 128);
    let d1 = start_running(&mut timeout_limit, &root, 30, 0);
    let o1 = timeout_limit.report_model_retryable_failure(
        d1.request_id,
        RetryFailureReport {
            error: RetryErrorInfo {
                agos_code: "timeout".to_owned(),
                message: "timeout".to_owned(),
            },
            retry_after_ms: None,
            is_timeout: true,
        },
        0,
    );
    assert!(matches!(o1, RetryFailureOutcome::Scheduled { .. }));
    timeout_limit.tick(10);
    let d2 = timeout_limit.dispatch_ready(10).pop().unwrap();
    let o2 = timeout_limit.report_model_retryable_failure(
        d2.request_id,
        RetryFailureReport {
            error: RetryErrorInfo {
                agos_code: "timeout".to_owned(),
                message: "timeout".to_owned(),
            },
            retry_after_ms: None,
            is_timeout: true,
        },
        10,
    );
    assert!(matches!(o2, RetryFailureOutcome::Exhausted { .. }));
    assert_eq!(timeout_limit.metrics_snapshot(10).retry_count, 1);

    // Non-timeout failures ignore max_timeout_retries.
    let root = add_root(&mut timeout_limit, 7, 831, 128);
    let d = start_running(&mut timeout_limit, &root, 31, 0);
    let non_timeout = timeout_limit.report_model_retryable_failure(
        d.request_id,
        retry_report("temp", "not a timeout"),
        0,
    );
    assert!(matches!(non_timeout, RetryFailureOutcome::Scheduled { .. }));
}

// RetryWait is unbounded, excluded from max_queued_turns, and promoted due
// entries are never rejected/evicted even when the ready queue exceeds the cap.
#[test]
fn retry_wait_queue_unbounded_and_excluded_from_admission_limit() {
    let mut scheduler = scheduler_with(SchedulerConfig {
        max_concurrent_requests: 0,
        max_queued_turns: 1,
        retry: RetryPolicy {
            initial_delay_ms: 10,
            jitter_fraction: 0.0,
            ..RetryPolicy::default()
        },
        ..SchedulerConfig::default()
    });
    scheduler.register_bot(bot_id(1), 128).unwrap();
    let mut retry_threads = Vec::new();
    for n in 0..4 {
        let thread = thread_id(900 + n);
        scheduler
            .register_root_thread(thread.clone(), &bot_id(1))
            .unwrap();
        scheduler
            .enqueue_turn(&thread, turn_req(100 + n), 0)
            .unwrap();
        let dispatch = scheduler.dispatch_ready(0).pop().unwrap();
        let outcome = scheduler.report_model_retryable_failure(
            dispatch.request_id,
            RetryFailureReport {
                error: RetryErrorInfo {
                    agos_code: "temp".to_owned(),
                    message: "retry".to_owned(),
                },
                retry_after_ms: Some(10 * (4 - n)),
                is_timeout: false,
            },
            0,
        );
        assert!(matches!(outcome, RetryFailureOutcome::Scheduled { .. }));
        retry_threads.push(thread);
    }
    // All four are in RetryWait even though max_queued_turns is 1.
    assert_eq!(scheduler.retry_wait_order().len(), 4);
    assert_eq!(scheduler.metrics_snapshot(0).queues.retry_wait, 4);
    assert_eq!(scheduler.metrics_snapshot(0).admission_rejected, 0);

    // Ordering by next_attempt_at then wake seq: deadlines are 40, 30, 20, 10
    // for threads 900..903 -> promoted order 903, 902, 901, 900.
    let expected = vec![
        retry_threads[3].clone(),
        retry_threads[2].clone(),
        retry_threads[1].clone(),
        retry_threads[0].clone(),
    ];
    assert_eq!(scheduler.retry_wait_order(), expected);

    // A new admission still uses the Ready+Queued cap of 1 (retry wait excluded).
    let extra = thread_id(910);
    scheduler
        .register_root_thread(extra.clone(), &bot_id(1))
        .unwrap();
    scheduler.enqueue_turn(&extra, turn_req(110), 0).unwrap();
    let rejected_thread = thread_id(911);
    scheduler
        .register_root_thread(rejected_thread.clone(), &bot_id(1))
        .unwrap();
    let rejected = scheduler
        .enqueue_turn(&rejected_thread, turn_req(111), 0)
        .unwrap_err();
    assert_eq!(
        rejected,
        SchedulerError::QuotaExceeded {
            max_queued_turns: 1
        }
    );
    assert!(rejected.is_retryable());
    assert_eq!(scheduler.metrics_snapshot(0).admission_rejected, 1);

    // Tick at 10 promotes only the due retry; promotion is not rejected by cap
    // and preserves original wake sequence.
    let tick = scheduler.tick(10);
    assert_eq!(tick.promoted, vec![retry_threads[3].clone()]);
    assert_eq!(scheduler.metrics_snapshot(10).queues.ready, 2);
    assert_eq!(scheduler.metrics_snapshot(10).queues.retry_wait, 3);

    // Tick at 40 promotes the remaining three; ready count exceeds cap without eviction.
    let tick = scheduler.tick(40);
    assert_eq!(
        tick.promoted,
        vec![
            retry_threads[2].clone(),
            retry_threads[1].clone(),
            retry_threads[0].clone()
        ]
    );
    assert_eq!(scheduler.metrics_snapshot(40).queues.ready, 5);
    assert_eq!(scheduler.metrics_snapshot(40).queues.retry_wait, 0);
    assert_eq!(scheduler.next_retry_deadline_ms(), None);

    // Preserved wake seq: retry_threads[3] originally got wake 4, extra got wake 5.
    // With equal priority, retry wake 4 must be dispatched before extra wake 5.
    let dispatches = scheduler.dispatch_ready(40);
    let order: Vec<_> = dispatches.iter().map(|d| d.thread_id.clone()).collect();
    let pos_retry = order.iter().position(|id| id == &retry_threads[3]).unwrap();
    let pos_extra = order.iter().position(|id| id == &extra).unwrap();
    assert!(pos_retry < pos_extra);
    // All ready+retry entries still had their original wakes: 903 wake 4, extra wake 5.
    assert_eq!(dispatches[pos_retry].wake_seq, 4);
    assert_eq!(dispatches[pos_extra].wake_seq, 5);
    let _ = rejected_thread;
}

// max_queued_turns counts Ready + QueuedForSlot only (not RunningModel), rejects
// with a retryable signal, and duplicate enqueue is TurnAlreadyActive.
#[test]
fn admission_limit_counts_ready_and_queued_for_slot_only() {
    let mut scheduler = scheduler_with(SchedulerConfig {
        max_concurrent_requests: 1,
        max_queued_turns: 1,
        ..SchedulerConfig::default()
    });
    let t1 = add_root(&mut scheduler, 1, 1000, 128);
    let t2 = add_root(&mut scheduler, 2, 1001, 128);
    let t3 = add_root(&mut scheduler, 3, 1002, 128);

    scheduler.enqueue_turn(&t1, turn_req(1), 0).unwrap();
    let rejected = scheduler.enqueue_turn(&t2, turn_req(2), 0).unwrap_err();
    assert_eq!(
        rejected,
        SchedulerError::QuotaExceeded {
            max_queued_turns: 1
        }
    );
    assert!(rejected.is_retryable());
    assert_eq!(scheduler.metrics_snapshot(0).admission_rejected, 1);
    assert_eq!(scheduler.phase(&t2), Some(ThreadPhase::Blocked));

    // Duplicate enqueue for a Thread with an active turn is not a quota rejection.
    assert_eq!(
        scheduler.enqueue_turn(&t1, turn_req(3), 0),
        Err(SchedulerError::TurnAlreadyActive {
            thread_id: t1.clone()
        })
    );
    assert_eq!(scheduler.metrics_snapshot(0).admission_rejected, 1);

    // RunningModel is not counted in Ready+Queued.
    let first = scheduler.dispatch_ready(0);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].thread_id, t1);
    assert_eq!(scheduler.phase(&t1), Some(ThreadPhase::RunningModel));
    scheduler.enqueue_turn(&t2, turn_req(2), 10).unwrap();
    assert_eq!(scheduler.metrics_snapshot(10).queues.ready, 1);

    // T2 moves to QueuedForSlot and still counts toward the limit.
    assert!(scheduler.dispatch_ready(20).is_empty());
    assert_eq!(scheduler.phase(&t2), Some(ThreadPhase::QueuedForSlot));
    assert_eq!(
        scheduler.enqueue_turn(&t3, turn_req(4), 20),
        Err(SchedulerError::QuotaExceeded {
            max_queued_turns: 1
        })
    );
    assert_eq!(scheduler.metrics_snapshot(20).admission_rejected, 2);

    // Completing T1 frees its slot; T2 runs and no longer counts, so T3 is admitted.
    scheduler.complete_model_success(first[0].request_id, ModelCompletion::Finished, 30);
    assert_eq!(scheduler.phase(&t1), Some(ThreadPhase::Blocked));
    let second = scheduler.dispatch_ready(30);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].thread_id, t2);
    assert_eq!(scheduler.metrics_snapshot(30).queues.queued_for_slot, 0);
    scheduler.enqueue_turn(&t3, turn_req(4), 30).unwrap();
    assert_eq!(scheduler.metrics_snapshot(30).admission_rejected, 2);

    // max_queued_turns = 0 rejects every new scheduling-ready turn.
    let mut zero_cap = scheduler_with(SchedulerConfig {
        max_queued_turns: 0,
        ..SchedulerConfig::default()
    });
    let z = add_root(&mut zero_cap, 4, 1003, 128);
    assert_eq!(
        zero_cap.enqueue_turn(&z, turn_req(5), 0),
        Err(SchedulerError::QuotaExceeded {
            max_queued_turns: 0
        })
    );
    assert_eq!(zero_cap.metrics_snapshot(0).admission_rejected, 1);
}

// Phase derivation is mutually exclusive; WaitingChild wins over other tools in
// the same Step; WaitingChild/RunningTools hold no slot.
#[test]
fn phases_mutually_exclusive_and_multi_tool_precedence() {
    let mut scheduler = default_scheduler();
    let parent = add_root(&mut scheduler, 1, 1100, 90);
    let child = add_child(&mut scheduler, &parent, 1101, Some(150));

    put_in_tools(&mut scheduler, &parent, 1, 2, &["tool_a", "wait_tool"], 0);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let metrics = scheduler.metrics_snapshot(0);
    assert_eq!(metrics.threads.running_tools, 1);
    assert_eq!(metrics.threads.waiting_child, 0);
    assert_eq!(metrics.queues.waiting_child, 0);
    assert_eq!(metrics.slots.global.used, 0);

    scheduler
        .begin_child_wait(&parent, &child, "wait_tool")
        .unwrap();
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    let metrics = scheduler.metrics_snapshot(0);
    assert_eq!(metrics.threads.waiting_child, 1);
    assert_eq!(metrics.threads.running_tools, 0);
    assert_eq!(metrics.queues.waiting_child, 1);
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.slots.global.used, 0);

    // Finishing another tool does not change WaitingChild while the wait edge lives.
    let finish_other = scheduler.finish_tool_call(&parent, "tool_a", 10).unwrap();
    assert!(finish_other.tool_removed);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));

    // Removing the wait edge with the wait tool still active falls back to RunningTools.
    scheduler
        .timeout_child_wait(&parent, &child, "wait_tool")
        .unwrap();
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let metrics = scheduler.metrics_snapshot(20);
    assert_eq!(metrics.threads.running_tools, 1);
    assert_eq!(metrics.threads.waiting_child, 0);

    // Finishing the final tool returns to Ready; metrics count it in queues only.
    let finish_wait = scheduler
        .finish_tool_call(&parent, "wait_tool", 30)
        .unwrap();
    assert!(finish_wait.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
    let metrics = scheduler.metrics_snapshot(30);
    assert_eq!(metrics.queues.ready, 1);
    assert_eq!(metrics.queues.by_priority.len(), 1);
    assert_eq!(
        metrics.queues.by_priority[0],
        PriorityQueueMetrics {
            priority: 90,
            ready: 1,
            queued_for_slot: 0,
            retry_wait: 0,
        }
    );
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.threads.running_tools, 0);
    assert_eq!(metrics.threads.waiting_child, 0);
    // The child Thread remains Blocked while the parent is Ready.
    assert_eq!(metrics.threads.blocked, 1);

    // Dispatch moves Ready -> RunningModel (single mutually exclusive count).
    let dispatch = scheduler.dispatch_ready(40).pop().unwrap();
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningModel));
    let metrics = scheduler.metrics_snapshot(40);
    assert_eq!(metrics.threads.running_model, 1);
    assert_eq!(metrics.threads.running_tools, 0);
    assert_eq!(metrics.threads.blocked, 1);
    assert_eq!(metrics.queues.ready, 0);

    scheduler.complete_model_success(dispatch.request_id, ModelCompletion::Finished, 50);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Blocked));
    let metrics = scheduler.metrics_snapshot(50);
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.threads.blocked, 2);
    assert_eq!(metrics.slots.global.used, 0);
}

// Current effective-priority changes reorder queues without preempting a
// RunningModel child; the running request record is updated.
#[test]
fn inv_sched_4_priority_change_updates_running_record_without_preemption() {
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let mut scheduler = scheduler_with(config);
    let parent = add_root(&mut scheduler, 1, 1200, 20);
    let child = add_child(&mut scheduler, &parent, 1201, Some(180));
    put_in_tools(&mut scheduler, &parent, 1, 2, &["wait_child"], 0);

    // Start child's model request first (holds the only slot).
    let dispatch = start_running(&mut scheduler, &child, 3, 0);
    assert_eq!(scheduler.phase(&child), Some(ThreadPhase::RunningModel));
    let before = scheduler.running_request(dispatch.request_id).unwrap();
    assert_eq!(before.effective_priority, 180);

    // Parent waits child: child's effective priority becomes 20, running stays.
    scheduler
        .begin_child_wait(&parent, &child, "wait_child")
        .unwrap();
    assert_eq!(scheduler.effective_priority(&child), Some(20));
    assert_eq!(scheduler.phase(&child), Some(ThreadPhase::RunningModel));
    let after = scheduler.running_request(dispatch.request_id).unwrap();
    assert_eq!(after.effective_priority, 20);
    assert!(!after.cancelled);
    assert_eq!(scheduler.metrics_snapshot(0).slots.global.used, 1);

    // Edge removal restores child priority; running request record updates again.
    scheduler
        .timeout_child_wait(&parent, &child, "wait_child")
        .unwrap();
    assert_eq!(scheduler.effective_priority(&child), Some(180));
    assert_eq!(
        scheduler
            .running_request(dispatch.request_id)
            .unwrap()
            .effective_priority,
        180
    );
    assert_eq!(scheduler.phase(&child), Some(ThreadPhase::RunningModel));
}

// Full metrics snapshot projection: queues, by_priority, slots, threads, jobs,
// wait_ms, and all counters.
#[test]
fn metrics_snapshot_full_fields_and_wait_ms_projection() {
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        max_queued_turns: 2,
        model_pools: vec![ModelPoolConfig::new("mock", "mock", "*", 0)],
        retry: RetryPolicy {
            initial_delay_ms: 1000,
            jitter_fraction: 0.0,
            ..RetryPolicy::default()
        },
    };
    let mut scheduler = scheduler_with(config);
    let t1 = add_root(&mut scheduler, 1, 1300, 10);
    let t2 = add_root(&mut scheduler, 2, 1301, 20);
    let t3 = add_root(&mut scheduler, 3, 1302, 20);
    let _t4 = add_root(&mut scheduler, 4, 1303, 30);

    scheduler.enqueue_turn(&t1, turn_req(1), 100).unwrap();
    scheduler.enqueue_turn(&t2, turn_req(2), 300).unwrap();

    let snapshot = scheduler.metrics_snapshot(500);
    assert_eq!(
        snapshot.queues,
        agos_scheduler::QueueMetrics {
            ready: 2,
            queued_for_slot: 0,
            retry_wait: 0,
            waiting_child: 0,
            by_priority: vec![
                PriorityQueueMetrics {
                    priority: 10,
                    ready: 1,
                    queued_for_slot: 0,
                    retry_wait: 0,
                },
                PriorityQueueMetrics {
                    priority: 20,
                    ready: 1,
                    queued_for_slot: 0,
                    retry_wait: 0,
                },
            ],
        }
    );
    assert_eq!(snapshot.slots.global.used, 0);
    assert_eq!(snapshot.slots.global.limit, 1);
    assert_eq!(
        snapshot.slots.pools,
        vec![agos_scheduler::PoolSlotMetrics {
            name: "mock".to_owned(),
            used: 0,
            limit: 0,
        }]
    );
    assert_eq!(snapshot.threads.running_model, 0);
    assert_eq!(snapshot.threads.running_tools, 0);
    assert_eq!(snapshot.threads.waiting_child, 0);
    assert_eq!(snapshot.threads.blocked, 2); // T3 and T4 are Blocked.
    assert_eq!(snapshot.jobs.running, 0);
    assert_eq!(snapshot.wait_ms.total, 0);
    assert_eq!(snapshot.wait_ms.max, 0);
    assert_eq!(snapshot.wait_ms.current_max, 400);

    // Dispatch at 500: T1 granted, T2 becomes QueuedForSlot; wait 400 recorded.
    let dispatch = scheduler.dispatch_ready(500).pop().unwrap();
    assert_eq!(dispatch.thread_id, t1);
    let snapshot = scheduler.metrics_snapshot(600);
    assert_eq!(snapshot.queues.ready, 0);
    assert_eq!(snapshot.queues.queued_for_slot, 1);
    assert_eq!(
        snapshot.queues.by_priority,
        vec![PriorityQueueMetrics {
            priority: 20,
            ready: 0,
            queued_for_slot: 1,
            retry_wait: 0,
        }]
    );
    assert_eq!(snapshot.wait_ms.total, 400);
    assert_eq!(snapshot.wait_ms.max, 400);
    assert_eq!(snapshot.wait_ms.current_max, 300);
    assert_eq!(snapshot.threads.running_model, 1);
    assert_eq!(snapshot.slots.global.used, 1);

    // T3 admitted at 600 while T2 is queued (Ready+Queued=1 before admission).
    scheduler.enqueue_turn(&t3, turn_req(3), 600).unwrap();
    scheduler.report_job_counts(2, 1);
    let snapshot = scheduler.metrics_snapshot(700);
    assert_eq!(snapshot.queues.ready, 1);
    assert_eq!(snapshot.queues.queued_for_slot, 1);
    assert_eq!(
        snapshot.queues.by_priority,
        vec![PriorityQueueMetrics {
            priority: 20,
            ready: 1,
            queued_for_slot: 1,
            retry_wait: 0,
        }]
    );
    assert_eq!(snapshot.wait_ms.current_max, 400);
    assert_eq!(snapshot.jobs.running, 2);
    assert_eq!(snapshot.jobs.backgrounded, 1);

    // T1 retryable failure at 800 -> RetryWait at 1800; slot released.
    let retry = scheduler.report_model_retryable_failure(
        dispatch.request_id,
        retry_report("temp", "retry"),
        800,
    );
    assert!(matches!(retry, RetryFailureOutcome::Scheduled { .. }));
    let snapshot = scheduler.metrics_snapshot(800);
    assert_eq!(snapshot.queues.ready, 1);
    assert_eq!(snapshot.queues.queued_for_slot, 1);
    assert_eq!(snapshot.queues.retry_wait, 1);
    assert_eq!(
        snapshot.queues.by_priority,
        vec![
            PriorityQueueMetrics {
                priority: 10,
                ready: 0,
                queued_for_slot: 0,
                retry_wait: 1,
            },
            PriorityQueueMetrics {
                priority: 20,
                ready: 1,
                queued_for_slot: 1,
                retry_wait: 0,
            },
        ]
    );
    assert_eq!(snapshot.slots.global.used, 0);
    assert_eq!(snapshot.threads.running_model, 0);
    assert_eq!(snapshot.retry_count, 1);

    // Dispatch at 900: T2 (wake earlier) granted; T3 remains QueuedForSlot.
    let dispatch2 = scheduler.dispatch_ready(900).pop().unwrap();
    assert_eq!(dispatch2.thread_id, t2);
    let snapshot = scheduler.metrics_snapshot(1000);
    // T2 waited 300..900 = 600; total 400+600=1000; max=600.
    assert_eq!(snapshot.wait_ms.total, 1000);
    assert_eq!(snapshot.wait_ms.max, 600);
    // T3 is queued from 600: current max = 400.
    assert_eq!(snapshot.wait_ms.current_max, 400);
    assert_eq!(snapshot.queues.queued_for_slot, 1);
    assert_eq!(snapshot.queues.ready, 0);
    assert_eq!(snapshot.queues.retry_wait, 1);
    assert_eq!(snapshot.threads.running_model, 1);
    assert_eq!(snapshot.threads.blocked, 1);

    // Tick at 1800 promotes T1; retry uses ready_since=1800.
    let tick = scheduler.tick(1800);
    assert_eq!(tick.promoted, vec![t1.clone()]);
    let snapshot = scheduler.metrics_snapshot(1900);
    assert_eq!(snapshot.queues.retry_wait, 0);
    assert_eq!(snapshot.queues.ready, 1);
    // T3 queued since 600 => 1300; T1 ready since 1800 => 100.
    assert_eq!(snapshot.wait_ms.current_max, 1300);
    assert_eq!(snapshot.cancel_count, 0);
    assert_eq!(snapshot.interrupt_count, 0);
    assert_eq!(snapshot.admission_rejected, 0);
    assert_eq!(snapshot.retry_count, 1);
}

// Lifecycle forced termination cascades to the subtree, cleans all queues,
// retries, tools, waits, cancels running leases without releasing slots early,
// ignores late results, restores external priorities, and supports delete upgrade.
#[test]
fn lifecycle_terminate_delete_recursive_cleanup_slots_and_cancel_count() {
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let mut scheduler = scheduler_with(config);
    let p = add_root(&mut scheduler, 1, 1400, 50);
    let t = add_child(&mut scheduler, &p, 1401, Some(150));
    let a = add_child(&mut scheduler, &t, 1402, Some(200));
    let b = add_child(&mut scheduler, &t, 1403, Some(210));
    let g = add_child(&mut scheduler, &a, 1404, Some(250));
    let h = add_child(&mut scheduler, &t, 1405, Some(220));

    put_in_tools(&mut scheduler, &a, 1, 2, &["call_a"], 0);
    put_in_tools(&mut scheduler, &t, 3, 4, &["call_t"], 0);
    put_in_tools(&mut scheduler, &p, 5, 6, &["call_p"], 0);
    scheduler.begin_child_wait(&t, &a, "call_t").unwrap();
    scheduler.begin_child_wait(&p, &t, "call_p").unwrap();
    assert_eq!(scheduler.effective_priority(&t), Some(50));
    assert_eq!(scheduler.effective_priority(&a), Some(50));

    // G is Ready; H is RunningModel holding the only global slot.
    let enqueued_g = scheduler.enqueue_turn(&g, turn_req(7), 0).unwrap();
    let dispatch_h = start_running(&mut scheduler, &h, 8, 0);
    assert_eq!(scheduler.metrics_snapshot(0).slots.global.used, 1);

    let outcome = scheduler
        .apply_lifecycle(&t, LifecycleOperation::Terminate)
        .unwrap();
    // Active turns cancelled: T (Tools), A (Tools), G (Ready), H (RunningModel).
    // B is Blocked and not a cancelled turn.
    assert_eq!(outcome.cancelled_turns, 4);
    // Deterministic pre-order: root T, then children A/B/H by ThreadId with
    // A's child G visited immediately after A before T's later children.
    let expected = vec![t.clone(), a.clone(), g.clone(), b.clone(), h.clone()];
    assert_eq!(outcome.affected_thread_ids, expected);
    assert_eq!(scheduler.metrics_snapshot(10).cancel_count, 4);

    for thread in [&t, &a, &b, &g, &h] {
        assert_eq!(
            scheduler.lifecycle(thread),
            Some(ThreadLifecycle::Terminated)
        );
        assert_eq!(scheduler.phase(thread), None);
        assert_eq!(
            scheduler.enqueue_turn(thread, turn_req(99), 10),
            Err(SchedulerError::ThreadNotActive {
                thread_id: thread.clone(),
                lifecycle: ThreadLifecycle::Terminated,
            })
        );
    }
    assert_eq!(scheduler.lifecycle(&p), Some(ThreadLifecycle::Active));
    assert_eq!(scheduler.phase(&p), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.effective_priority(&p), Some(50));
    assert_eq!(scheduler.effective_priority(&a), Some(200));

    // Internal and external wait edges are removed; ended calls are reported.
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.waiting_on(&p), Some(Vec::new()));
    assert_eq!(scheduler.waiters(&t), None);
    let ended: BTreeSet<_> = outcome
        .ended_wait_calls
        .iter()
        .map(|call| {
            (
                call.parent.clone(),
                call.child.clone(),
                call.call_id.clone(),
            )
        })
        .collect();
    let expected_ended: BTreeSet<_> = [
        (p.clone(), t.clone(), "call_p".to_owned()),
        (t.clone(), a.clone(), "call_t".to_owned()),
    ]
    .into_iter()
    .collect();
    assert_eq!(ended, expected_ended);

    // G's Ready entry is removed; H's lease still holds the slot until actual return.
    assert!(scheduler.ready_order().is_empty());
    assert_eq!(scheduler.metrics_snapshot(10).slots.global.used, 1);
    assert_eq!(scheduler.in_flight_count(), 1);
    assert_eq!(scheduler.metrics_snapshot(10).threads.running_model, 0);
    let running_h = scheduler.running_request(dispatch_h.request_id).unwrap();
    assert!(running_h.cancelled);

    // Late completion/release is ignored and idempotently releases the slot once.
    let late =
        scheduler.complete_model_success(dispatch_h.request_id, ModelCompletion::Finished, 20);
    assert!(late.released_slot);
    assert!(!late.applied);
    assert_eq!(scheduler.metrics_snapshot(20).slots.global.used, 0);
    assert_eq!(scheduler.in_flight_count(), 0);
    let duplicate_late =
        scheduler.complete_model_success(dispatch_h.request_id, ModelCompletion::Finished, 20);
    assert!(!duplicate_late.released_slot);
    assert!(!duplicate_late.applied);
    assert!(!scheduler.release_model_slot(dispatch_h.request_id).released);
    assert_eq!(scheduler.lifecycle(&h), Some(ThreadLifecycle::Terminated));
    assert_eq!(scheduler.metrics_snapshot(20).cancel_count, 4);
    let _ = enqueued_g;

    // Repeated terminate is an idempotent empty outcome and does not double count.
    let repeat = scheduler
        .apply_lifecycle(&t, LifecycleOperation::Terminate)
        .unwrap();
    assert!(repeat.affected_thread_ids.is_empty());
    assert_eq!(repeat.cancelled_turns, 0);
    assert_eq!(scheduler.metrics_snapshot(30).cancel_count, 4);

    // Delete upgrades Terminated -> Deleted for root and descendants; repeated delete is empty.
    let delete = scheduler
        .apply_lifecycle(&t, LifecycleOperation::Delete)
        .unwrap();
    assert_eq!(delete.affected_thread_ids, expected);
    assert_eq!(delete.cancelled_turns, 0);
    for thread in [&t, &a, &b, &g, &h] {
        assert_eq!(scheduler.lifecycle(thread), Some(ThreadLifecycle::Deleted));
    }
    let repeat_delete = scheduler
        .apply_lifecycle(&t, LifecycleOperation::Delete)
        .unwrap();
    assert!(repeat_delete.affected_thread_ids.is_empty());
    // Terminate never downgrades Deleted.
    let terminate_deleted = scheduler
        .apply_lifecycle(&t, LifecycleOperation::Terminate)
        .unwrap();
    assert!(terminate_deleted.affected_thread_ids.is_empty());
    assert_eq!(scheduler.lifecycle(&t), Some(ThreadLifecycle::Deleted));
}

// Interrupt recursively cancels active descendants, clears retry/tools/waits,
// keeps Threads Active and Blocked, restores external waiters, and never
// releases in-flight model slots early.
#[test]
fn interrupt_recursive_cleanup_priorities_and_late_release() {
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let mut scheduler = scheduler_with(config);
    let p = add_root(&mut scheduler, 1, 1500, 100);
    let t = add_child(&mut scheduler, &p, 1501, Some(150));
    let a = add_child(&mut scheduler, &t, 1502, Some(200));
    let b = add_child(&mut scheduler, &t, 1503, Some(210));
    let c = add_child(&mut scheduler, &t, 1504, Some(220));

    put_in_tools(&mut scheduler, &a, 1, 2, &["call_a"], 0);
    put_in_tools(&mut scheduler, &t, 3, 4, &["call_t"], 0);
    put_in_tools(&mut scheduler, &p, 5, 6, &["call_p"], 0);
    scheduler.begin_child_wait(&t, &a, "call_t").unwrap();
    scheduler.begin_child_wait(&p, &t, "call_p").unwrap();
    assert_eq!(scheduler.effective_priority(&t), Some(100));
    assert_eq!(scheduler.effective_priority(&a), Some(100));

    // B is RetryWait; C is RunningModel holding the only slot.
    scheduler.enqueue_turn(&b, turn_req(7), 0).unwrap();
    let dispatch_b = scheduler.dispatch_ready(0).pop().unwrap();
    let _ = scheduler.report_model_retryable_failure(
        dispatch_b.request_id,
        retry_report("temp", "retry"),
        0,
    );
    assert_eq!(scheduler.phase(&b), Some(ThreadPhase::RetryWait));
    let dispatch_c = start_running(&mut scheduler, &c, 8, 0);
    assert_eq!(scheduler.metrics_snapshot(0).slots.global.used, 1);

    let outcome = scheduler.interrupt(&t).unwrap();
    // T (Tools), A (Tools), B (RetryWait), C (RunningModel) each had an active turn.
    assert_eq!(outcome.cancelled_turns, 4);
    let affected: BTreeSet<_> = outcome.affected_thread_ids.iter().cloned().collect();
    let expected: BTreeSet<_> = [t.clone(), a.clone(), b.clone(), c.clone()]
        .into_iter()
        .collect();
    assert_eq!(affected, expected);

    for thread in [&t, &a, &b, &c] {
        assert_eq!(scheduler.lifecycle(thread), Some(ThreadLifecycle::Active));
        assert_eq!(scheduler.phase(thread), Some(ThreadPhase::Blocked));
        assert!(scheduler.thread_snapshot(thread).unwrap().turn_finished);
    }
    assert_eq!(scheduler.metrics_snapshot(10).interrupt_count, 4);
    assert_eq!(scheduler.metrics_snapshot(10).cancel_count, 0);
    assert_eq!(
        scheduler.retry_wait_order(),
        Vec::<agos_domain::ThreadId>::new()
    );
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.waiting_on(&p), Some(Vec::new()));
    assert_eq!(scheduler.phase(&p), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.effective_priority(&t), Some(150));
    assert_eq!(scheduler.effective_priority(&a), Some(200));

    // C's cancelled lease still holds the slot until the driver actually returns.
    assert_eq!(scheduler.metrics_snapshot(10).slots.global.used, 1);
    assert_eq!(scheduler.in_flight_count(), 1);
    assert!(
        scheduler
            .running_request(dispatch_c.request_id)
            .unwrap()
            .cancelled
    );
    let late =
        scheduler.complete_model_success(dispatch_c.request_id, ModelCompletion::Finished, 20);
    assert!(late.released_slot);
    assert!(!late.applied);
    assert_eq!(scheduler.metrics_snapshot(20).slots.global.used, 0);
    assert_eq!(scheduler.phase(&c), Some(ThreadPhase::Blocked));
    assert_eq!(scheduler.metrics_snapshot(20).interrupt_count, 4);

    // P's wait tool call can finish and return to Ready with its continuation.
    let finish_p = scheduler.finish_tool_call(&p, "call_p", 30).unwrap();
    assert!(finish_p.tool_removed);
    assert!(!finish_p.wait_ref_removed); // edge already removed by interrupt.
    assert!(finish_p.continuation_ready);
    assert_eq!(scheduler.phase(&p), Some(ThreadPhase::Ready));

    // Repeated interrupt has no active turns and does not increment the counter.
    let repeat = scheduler.interrupt(&t).unwrap();
    assert_eq!(repeat.cancelled_turns, 0);
    assert_eq!(scheduler.metrics_snapshot(40).interrupt_count, 4);

    // Finish P's continuation so it does not occupy the only slot below.
    let dispatch_p = scheduler.dispatch_ready(40).pop().unwrap();
    assert_eq!(dispatch_p.thread_id, p);
    scheduler.complete_model_success(dispatch_p.request_id, ModelCompletion::Finished, 45);
    assert_eq!(scheduler.phase(&p), Some(ThreadPhase::Blocked));

    // Interrupted Threads stay Active and can be enqueued again for new work.
    let dispatch_t = start_running(&mut scheduler, &t, 50, 50);
    assert_eq!(scheduler.phase(&t), Some(ThreadPhase::RunningModel));
    assert!(!scheduler.thread_snapshot(&t).unwrap().turn_finished);
    scheduler.complete_model_success(dispatch_t.request_id, ModelCompletion::Finished, 60);
    assert_eq!(scheduler.phase(&t), Some(ThreadPhase::Blocked));
}

// Bot deletion cascades to all Threads, cancels active turns, and is idempotent.
#[test]
fn delete_bot_cascades_and_cleans_threads() {
    let mut scheduler = default_scheduler();
    scheduler.register_bot(bot_id(1), 128).unwrap();
    scheduler.register_bot(bot_id(2), 128).unwrap();
    let a = add_root_under_bot(&mut scheduler, 1, 1600);
    let b = add_child(&mut scheduler, &a, 1601, None);
    let other = add_root_under_bot(&mut scheduler, 2, 1602);
    put_in_tools(&mut scheduler, &a, 1, 2, &["call_a"], 0);
    scheduler.enqueue_turn(&b, turn_req(3), 0).unwrap();

    let outcome = scheduler.delete_bot(&bot_id(1)).unwrap();
    assert_eq!(outcome.cancelled_turns, 2);
    assert_eq!(outcome.affected_thread_ids, vec![a.clone(), b.clone()]);
    assert_eq!(scheduler.lifecycle(&a), Some(ThreadLifecycle::Deleted));
    assert_eq!(scheduler.lifecycle(&b), Some(ThreadLifecycle::Deleted));
    assert_eq!(scheduler.lifecycle(&other), Some(ThreadLifecycle::Active));
    assert_eq!(scheduler.metrics_snapshot(10).cancel_count, 2);
    assert!(
        scheduler
            .delete_bot(&bot_id(1))
            .unwrap()
            .affected_thread_ids
            .is_empty()
    );
    assert_eq!(
        scheduler.delete_bot(&bot_id(99)),
        Err(SchedulerError::UnknownBot(bot_id(99)))
    );
}

// Lifecycle and bot deletion affected-id order: forest pre-order with roots
// sorted by ThreadId, node before children, children sorted by ThreadId,
// covering multiple roots, multiple children, deep trees, and childless roots.
#[test]
fn lifecycle_and_delete_bot_affected_ids_follow_forest_pre_order() {
    let mut scheduler = default_scheduler();
    scheduler.register_bot(bot_id(1), 128).unwrap();
    // Roots: 2000, 2005 (childless), 2010, 2020 (childless after sorting).
    let r1 = thread_id(2000);
    let r2 = thread_id(2010);
    let r3 = thread_id(2005);
    let r4 = thread_id(2020);
    for root in [&r1, &r3, &r2, &r4] {
        scheduler
            .register_root_thread(root.clone(), &bot_id(1))
            .unwrap();
    }
    let r1_c1 = add_child(&mut scheduler, &r1, 2003, None);
    let r1_c0 = add_child(&mut scheduler, &r1, 2001, None);
    let r1_c2 = add_child(&mut scheduler, &r1, 2004, None);
    let deep = add_child(&mut scheduler, &r1_c0, 2002, None);
    let r2_c = add_child(&mut scheduler, &r2, 2011, None);

    // Terminate subtree rooted at r1: exact pre-order [r1, r1_c0, deep, r1_c1, r1_c2].
    let terminate = scheduler
        .apply_lifecycle(&r1, LifecycleOperation::Terminate)
        .unwrap();
    assert_eq!(
        terminate.affected_thread_ids,
        vec![
            r1.clone(),
            r1_c0.clone(),
            deep.clone(),
            r1_c1.clone(),
            r1_c2.clone()
        ]
    );
    // Terminate a childless root.
    let childless = scheduler
        .apply_lifecycle(&r4, LifecycleOperation::Terminate)
        .unwrap();
    assert_eq!(childless.affected_thread_ids, vec![r4.clone()]);
    // Delete subtree rooted at already-terminated r1 upgrades all in same order.
    let delete = scheduler
        .apply_lifecycle(&r1, LifecycleOperation::Delete)
        .unwrap();
    assert_eq!(
        delete.affected_thread_ids,
        vec![
            r1.clone(),
            r1_c0.clone(),
            deep.clone(),
            r1_c1.clone(),
            r1_c2.clone()
        ]
    );
    // Delete root r4 (Terminated -> Deleted) is single-node order.
    let delete_root = scheduler
        .apply_lifecycle(&r4, LifecycleOperation::Delete)
        .unwrap();
    assert_eq!(delete_root.affected_thread_ids, vec![r4.clone()]);

    // Bot deletion returns the full forest pre-order: remaining roots sorted by
    // ThreadId (2005 childless, 2010 with child 2011, 2020 deleted skipped).
    let bot_delete = scheduler.delete_bot(&bot_id(1)).unwrap();
    assert_eq!(
        bot_delete.affected_thread_ids,
        vec![r3.clone(), r2.clone(), r2_c.clone()]
    );
    assert_eq!(scheduler.lifecycle(&r3), Some(ThreadLifecycle::Deleted));
    assert_eq!(scheduler.lifecycle(&r2), Some(ThreadLifecycle::Deleted));
    assert_eq!(scheduler.lifecycle(&r2_c), Some(ThreadLifecycle::Deleted));
}

// Tool phase continuation semantics: background/wait timeout/child completion
// only mutate wait edges and priorities; finish_tool_call reports the ready
// continuation transition and the next dispatch acquires a model slot for the
// stored continuation turn. Tool failure/cancel terminal reporting and interrupt
// cancellation follow the same terminal tool rule without leaking Ready state.
#[test]
fn tool_phase_continuation_foreground_background_wait_timeout_and_cancel() {
    let mut scheduler = default_scheduler();

    // 1. Foreground tool completion returns to Ready and dispatches the
    //    stored continuation turn with a fresh wake sequence and model slot.
    let foreground = add_root(&mut scheduler, 1, 2100, 128);
    put_in_tools(&mut scheduler, &foreground, 200, 202, &["shell"], 0);
    let finish_shell = scheduler
        .finish_tool_call(&foreground, "shell", 100)
        .unwrap();
    assert!(finish_shell.tool_removed);
    assert!(!finish_shell.wait_ref_removed);
    assert!(finish_shell.continuation_ready);
    assert_eq!(scheduler.phase(&foreground), Some(ThreadPhase::Ready));
    let dispatch = scheduler.dispatch_ready(150).pop().unwrap();
    assert_eq!(dispatch.thread_id, foreground);
    assert_eq!(dispatch.turn_id, turn_id(202));
    assert_eq!(dispatch.attempt, 1);
    assert_eq!(dispatch.wake_seq, 2);
    assert_eq!(
        scheduler.phase(&foreground),
        Some(ThreadPhase::RunningModel)
    );
    assert_eq!(scheduler.metrics_snapshot(150).slots.global.used, 1);
    scheduler.complete_model_success(dispatch.request_id, ModelCompletion::Finished, 160);
    assert_eq!(scheduler.phase(&foreground), Some(ThreadPhase::Blocked));
    assert_eq!(scheduler.metrics_snapshot(160).slots.global.used, 0);

    // 2. thread.background removes only the foreground call's wait ref; the
    //    child continues running, the wait tool must still be finished, and
    //    other active tools keep the parent in RunningTools until the last tool.
    let parent = add_root(&mut scheduler, 2, 2101, 60);
    let child = add_child(&mut scheduler, &parent, 2102, Some(150));
    put_in_tools(
        &mut scheduler,
        &parent,
        300,
        302,
        &["bg_call", "other_tool"],
        0,
    );
    put_in_tools(&mut scheduler, &child, 310, 311, &["child_tool"], 0);
    scheduler
        .begin_child_wait(&parent, &child, "bg_call")
        .unwrap();
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.effective_priority(&child), Some(60));
    let background = scheduler
        .background_foreground_tool(&parent, "bg_call")
        .unwrap();
    assert_eq!(background.removed_call_ids, vec!["bg_call".to_owned()]);
    assert!(background.edge_removed);
    assert_eq!(scheduler.waiting_on(&parent), Some(Vec::new()));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.phase(&child), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.effective_priority(&child), Some(150));
    let finish_bg = scheduler.finish_tool_call(&parent, "bg_call", 110).unwrap();
    assert!(finish_bg.tool_removed);
    assert!(!finish_bg.wait_ref_removed);
    assert!(!finish_bg.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let finish_other = scheduler
        .finish_tool_call(&parent, "other_tool", 120)
        .unwrap();
    assert!(finish_other.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
    let dispatch_parent = scheduler.dispatch_ready(130).pop().unwrap();
    assert_eq!(dispatch_parent.thread_id, parent);
    assert_eq!(dispatch_parent.turn_id, turn_id(302));
    scheduler.complete_model_success(dispatch_parent.request_id, ModelCompletion::Finished, 140);
    assert_eq!(scheduler.metrics_snapshot(140).slots.global.used, 0);

    // 3. Child completion feedback ends the shared wait edge atomically; the
    //    parent finishes its wait tool result and only the last tool returns Ready.
    let parent = add_root(&mut scheduler, 3, 2103, 70);
    let child = add_child(&mut scheduler, &parent, 2104, Some(170));
    put_in_tools(&mut scheduler, &parent, 400, 402, &["wait_a", "extra"], 0);
    scheduler
        .begin_child_wait(&parent, &child, "wait_a")
        .unwrap();
    let child_finished = scheduler.notify_child_turn_finished(&child).unwrap();
    assert_eq!(child_finished.removed_call_ids, vec!["wait_a".to_owned()]);
    assert!(child_finished.edge_removed);
    assert_eq!(scheduler.effective_priority(&child), Some(170));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let finish_wait = scheduler.finish_tool_call(&parent, "wait_a", 150).unwrap();
    assert!(finish_wait.tool_removed);
    assert!(!finish_wait.wait_ref_removed);
    assert!(!finish_wait.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let finish_extra = scheduler.finish_tool_call(&parent, "extra", 160).unwrap();
    assert!(finish_extra.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
    let dispatch_parent = scheduler.dispatch_ready(170).pop().unwrap();
    assert_eq!(dispatch_parent.turn_id, turn_id(402));
    scheduler.complete_model_success(dispatch_parent.request_id, ModelCompletion::Finished, 180);

    // 4. wait timeout removes only the wait reference, never cancels the child;
    //    completing the timed-out wait tool returns the parent to Ready.
    let parent = add_root(&mut scheduler, 4, 2105, 80);
    let child = add_child(&mut scheduler, &parent, 2106, Some(180));
    put_in_tools(&mut scheduler, &parent, 500, 502, &["wait_t"], 0);
    put_in_tools(&mut scheduler, &child, 510, 511, &["c_tool"], 0);
    scheduler
        .begin_child_wait(&parent, &child, "wait_t")
        .unwrap();
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    let timeout = scheduler
        .timeout_child_wait(&parent, &child, "wait_t")
        .unwrap();
    assert_eq!(timeout.removed_call_ids, vec!["wait_t".to_owned()]);
    assert!(timeout.edge_removed);
    assert_eq!(scheduler.lifecycle(&child), Some(ThreadLifecycle::Active));
    assert_eq!(scheduler.phase(&child), Some(ThreadPhase::RunningTools));
    assert_eq!(scheduler.effective_priority(&child), Some(180));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let finish_timeout = scheduler.finish_tool_call(&parent, "wait_t", 200).unwrap();
    assert!(finish_timeout.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
    let dispatch_parent = scheduler.dispatch_ready(210).pop().unwrap();
    assert_eq!(dispatch_parent.turn_id, turn_id(502));
    scheduler.complete_model_success(dispatch_parent.request_id, ModelCompletion::Finished, 220);

    // 5. Tool-level error/failure terminal completion uses the same finish
    //    command; only the last terminal tool returns Ready.
    let failed_tool = add_root(&mut scheduler, 5, 2107, 90);
    put_in_tools(
        &mut scheduler,
        &failed_tool,
        600,
        602,
        &["tool_error", "tool_ok"],
        0,
    );
    let finish_error = scheduler
        .finish_tool_call(&failed_tool, "tool_error", 300)
        .unwrap();
    assert!(!finish_error.continuation_ready);
    assert_eq!(
        scheduler.phase(&failed_tool),
        Some(ThreadPhase::RunningTools)
    );
    let finish_ok = scheduler
        .finish_tool_call(&failed_tool, "tool_ok", 310)
        .unwrap();
    assert!(finish_ok.continuation_ready);
    assert_eq!(scheduler.phase(&failed_tool), Some(ThreadPhase::Ready));

    // 6. Cancel/interrupt while tools are active clears the tool phase without
    //    creating a continuation Ready entry; a late tool finish is a no-op.
    let interrupted = add_root(&mut scheduler, 6, 2108, 100);
    put_in_tools(
        &mut scheduler,
        &interrupted,
        700,
        702,
        &["tool_cancelled"],
        0,
    );
    let interrupt = scheduler.interrupt(&interrupted).unwrap();
    assert_eq!(interrupt.cancelled_turns, 1);
    assert_eq!(scheduler.phase(&interrupted), Some(ThreadPhase::Blocked));
    let late_tool = scheduler
        .finish_tool_call(&interrupted, "tool_cancelled", 400)
        .unwrap();
    assert!(!late_tool.tool_removed);
    assert!(!late_tool.continuation_ready);
    assert_eq!(scheduler.phase(&interrupted), Some(ThreadPhase::Blocked));
    assert!(scheduler.ready_order().is_empty());

    // 7. Background with a concurrent shared wait keeps the edge/WaitingChild;
    //    finishing the backgrounded tool does not start continuation until the
    //    remaining wait call also times out and its tool finishes.
    let parent = add_root(&mut scheduler, 7, 2109, 50);
    let child = add_child(&mut scheduler, &parent, 2110, Some(250));
    put_in_tools(&mut scheduler, &parent, 800, 802, &["bg", "wait"], 0);
    scheduler.begin_child_wait(&parent, &child, "bg").unwrap();
    scheduler.begin_child_wait(&parent, &child, "wait").unwrap();
    let background = scheduler.background_foreground_tool(&parent, "bg").unwrap();
    assert!(!background.edge_removed);
    assert_eq!(background.remaining_wait_call_ids, vec!["wait".to_owned()]);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    let finish_bg = scheduler.finish_tool_call(&parent, "bg", 500).unwrap();
    assert!(!finish_bg.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    let timeout = scheduler
        .timeout_child_wait(&parent, &child, "wait")
        .unwrap();
    assert!(timeout.edge_removed);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));
    let finish_wait = scheduler.finish_tool_call(&parent, "wait", 510).unwrap();
    assert!(finish_wait.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
}

// finish_tool_call removes the active call's own shared wait-edge reference,
// deletes the edge only on the last reference, restores priority, and returns
// the continuation decision on the final tool; duplicate/unknown calls no-op.
#[test]
fn finish_tool_call_cleans_active_shared_wait_refs_and_is_idempotent() {
    let mut scheduler = default_scheduler();
    let parent = add_root(&mut scheduler, 1, 2300, 60);
    let child = add_child(&mut scheduler, &parent, 2301, Some(180));
    put_in_tools(
        &mut scheduler,
        &parent,
        1,
        2,
        &["wait_one", "wait_two", "other_tool"],
        0,
    );
    scheduler
        .begin_child_wait(&parent, &child, "wait_one")
        .unwrap();
    scheduler
        .begin_child_wait(&parent, &child, "wait_two")
        .unwrap();
    assert_eq!(
        scheduler.wait_call_ids(&parent, &child),
        Some(vec!["wait_one".to_owned(), "wait_two".to_owned()])
    );
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.effective_priority(&child), Some(60));

    let unknown = scheduler
        .finish_tool_call(&parent, "not_a_tool", 80)
        .unwrap();
    assert!(!unknown.tool_removed);
    assert!(!unknown.wait_ref_removed);
    assert!(!unknown.continuation_ready);

    let first = scheduler
        .finish_tool_call(&parent, "wait_one", 100)
        .unwrap();
    assert!(first.tool_removed);
    assert!(first.wait_ref_removed);
    assert!(!first.continuation_ready);
    assert_eq!(
        scheduler.wait_call_ids(&parent, &child),
        Some(vec!["wait_two".to_owned()])
    );
    assert_eq!(scheduler.wait_edge_count(), 1);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::WaitingChild));
    assert_eq!(scheduler.effective_priority(&child), Some(60));

    let duplicate = scheduler
        .finish_tool_call(&parent, "wait_one", 101)
        .unwrap();
    assert!(!duplicate.tool_removed);
    assert!(!duplicate.wait_ref_removed);
    assert!(!duplicate.continuation_ready);
    assert_eq!(
        scheduler.wait_call_ids(&parent, &child),
        Some(vec!["wait_two".to_owned()])
    );

    let second = scheduler
        .finish_tool_call(&parent, "wait_two", 110)
        .unwrap();
    assert!(second.tool_removed);
    assert!(second.wait_ref_removed);
    assert!(!second.continuation_ready);
    assert_eq!(scheduler.wait_edge_count(), 0);
    assert_eq!(scheduler.effective_priority(&child), Some(180));
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::RunningTools));

    let last = scheduler
        .finish_tool_call(&parent, "other_tool", 120)
        .unwrap();
    assert!(last.tool_removed);
    assert!(!last.wait_ref_removed);
    assert!(last.continuation_ready);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Ready));
    let dispatch = scheduler.dispatch_ready(130).pop().unwrap();
    assert_eq!(dispatch.thread_id, parent);
    assert_eq!(dispatch.turn_id, turn_id(2));
    scheduler.complete_model_success(dispatch.request_id, ModelCompletion::Finished, 140);
    assert_eq!(scheduler.phase(&parent), Some(ThreadPhase::Blocked));
}

// Determinism and storage-replay reconstruction: identical injected inputs give
// identical metrics/dispatches; a fresh scheduler rebuilds from persisted
// relations/work with no lingering wait edges or priority boosts.
#[test]
fn deterministic_replay_and_storage_rebuild_without_memory_wait_edges() {
    fn run_scenario() -> (Vec<u64>, SchedulerMetrics) {
        let mut scheduler = default_scheduler();
        let p = add_root(&mut scheduler, 1, 1700, 40);
        let c = add_child(&mut scheduler, &p, 1701, Some(160));
        let x = add_root(&mut scheduler, 2, 1702, 160);
        put_in_tools(&mut scheduler, &p, 1, 2, &["wait_c"], 0);
        scheduler.enqueue_turn(&c, turn_req(3), 100).unwrap();
        scheduler.enqueue_turn(&x, turn_req(4), 150).unwrap();
        scheduler.begin_child_wait(&p, &c, "wait_c").unwrap();
        let dispatches = scheduler.dispatch_ready(300);
        let wakes: Vec<u64> = dispatches.iter().map(|d| d.wake_seq).collect();
        (wakes, scheduler.metrics_snapshot(400))
    }
    let first = run_scenario();
    let second = run_scenario();
    assert_eq!(first, second);

    // Storage replay: rebuild Bot/Thread tree and runnable work in persistent
    // order. Wait edges are runtime-only, so the fresh scheduler has no edges
    // and no inherited priority boost; work order is deterministic.
    let mut rebuilt = default_scheduler();
    rebuilt.register_bot(bot_id(1), 128).unwrap();
    rebuilt.register_bot(bot_id(2), 128).unwrap();
    assert_eq!(
        rebuilt
            .register_root_thread(thread_id(1700), &bot_id(1))
            .unwrap(),
        128
    );
    assert_eq!(
        rebuilt
            .register_subthread(thread_id(1701), &thread_id(1700), Some(160))
            .unwrap(),
        160
    );
    assert_eq!(
        rebuilt
            .register_root_thread(thread_id(1702), &bot_id(2))
            .unwrap(),
        128
    );
    assert_eq!(
        rebuilt
            .set_base_priority(&thread_id(1700), 40)
            .unwrap()
            .changes
            .len(),
        1
    );
    rebuilt
        .enqueue_turn(&thread_id(1701), turn_req(3), 100)
        .unwrap();
    rebuilt
        .enqueue_turn(&thread_id(1702), turn_req(4), 150)
        .unwrap();
    assert_eq!(rebuilt.effective_priority(&thread_id(1701)), Some(160));
    assert_eq!(rebuilt.wait_edge_count(), 0);
    assert_eq!(rebuilt.waiters(&thread_id(1701)), None);
    assert_eq!(
        rebuilt.ready_order(),
        vec![thread_id(1702), thread_id(1701)]
    );
    let dispatches = rebuilt.dispatch_ready(300);
    assert_eq!(dispatches[0].thread_id, thread_id(1702));
    assert_eq!(dispatches[1].thread_id, thread_id(1701));
    assert_eq!(dispatches[0].wake_seq, 2);
    assert_eq!(dispatches[1].wake_seq, 1);

    // RetryWait does not persist: a fresh scheduler rebuilds work at base priority.
    let mut with_wait = default_scheduler();
    let parent = add_root(&mut with_wait, 3, 1710, 30);
    let child = add_child(&mut with_wait, &parent, 1711, Some(200));
    put_in_tools(&mut with_wait, &parent, 10, 11, &["wait"], 0);
    with_wait.enqueue_turn(&child, turn_req(12), 0).unwrap();
    with_wait.begin_child_wait(&parent, &child, "wait").unwrap();
    assert_eq!(with_wait.effective_priority(&child), Some(30));

    let mut restarted = default_scheduler();
    restarted.register_bot(bot_id(3), 30).unwrap();
    restarted
        .register_root_thread(thread_id(1710), &bot_id(3))
        .unwrap();
    restarted
        .register_subthread(thread_id(1711), &thread_id(1710), Some(200))
        .unwrap();
    restarted
        .enqueue_turn(&thread_id(1711), turn_req(12), 0)
        .unwrap();
    assert_eq!(restarted.effective_priority(&thread_id(1711)), Some(200));
    assert_eq!(restarted.wait_edge_count(), 0);
}

// Configuration validation and defaults.
#[test]
fn scheduler_config_defaults_and_validation() {
    let default = SchedulerConfig::default();
    assert_eq!(default.max_concurrent_requests, 0);
    assert_eq!(default.max_queued_turns, 1024);
    assert!(default.model_pools.is_empty());
    assert_eq!(default.retry.max_retry_attempts, -1);
    assert_eq!(default.retry.max_timeout_retries, -1);
    assert_eq!(default.retry.initial_delay_ms, 2000);
    assert_eq!(default.retry.backoff_multiplier, 2);
    assert_eq!(default.retry.max_delay_ms, 10000);
    assert_eq!(default.retry.jitter_fraction, 0.20);
    assert_eq!(default.retry.retry_after_max_ms, 900000);
    assert!(default.validate().is_ok());

    let invalid_cases = [
        SchedulerConfig {
            model_pools: vec![
                ModelPoolConfig::new("same", "a", "b", 0),
                ModelPoolConfig::new("same", "c", "d", 0),
            ],
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            model_pools: vec![ModelPoolConfig::new("", "a", "b", 0)],
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            model_pools: vec![ModelPoolConfig::new("pool", "", "b", 0)],
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            model_pools: vec![ModelPoolConfig::new("pool", "a", "", 0)],
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            retry: RetryPolicy {
                backoff_multiplier: 0,
                ..RetryPolicy::default()
            },
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            retry: RetryPolicy {
                max_delay_ms: 0,
                ..RetryPolicy::default()
            },
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            retry: RetryPolicy {
                jitter_fraction: 1.5,
                ..RetryPolicy::default()
            },
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            retry: RetryPolicy {
                jitter_fraction: f64::NAN,
                ..RetryPolicy::default()
            },
            ..SchedulerConfig::default()
        },
    ];
    for case in invalid_cases {
        assert!(matches!(
            Scheduler::new(case),
            Err(SchedulerError::InvalidConfig(_))
        ));
    }

    // Default Scheduler can be constructed directly.
    let scheduler = Scheduler::default();
    assert_eq!(scheduler.config(), &SchedulerConfig::default());
    let _ = default_scheduler();
    let _ = bot_id(0);
}
