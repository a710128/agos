//! Quota, retry wait, and metrics snapshot tests.

mod support;

use agos_domain::ThreadId;
use agos_scheduler::{CommandOutcome, SchedulerCommand, SchedulerError, ThreadPhase, WakeOutcome};
use support::{Harness, pool_config};

#[test]
fn quota_limits_only_ready_and_queued_turns_and_rejects_admission() {
    let mut h = Harness::new(pool_config(1, vec![]).with_max_queued_turns(2));
    let holder = h.thread();
    let queued = h.thread();
    let ready = h.thread();
    let rejected = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&queued, 100);
    h.register_root(&ready, 100);
    h.register_root(&rejected, 100);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.wake_and_request_slot(2, &queued, "m", "m");
    h.wake(2, &ready);
    // 2 threads are in QueuedForSlot + Ready, so the third new wake is rejected.
    assert_eq!(h.metrics().queues.queued_for_slot, 1);
    assert_eq!(h.metrics().queues.ready, 1);

    let error = h
        .handle(
            3,
            SchedulerCommand::RequestWake {
                thread_id: rejected.clone(),
                wake: true,
            },
        )
        .expect_err("quota exceeded");
    assert_eq!(error, SchedulerError::QuotaExceeded);
    assert_eq!(h.scheduler.phase(&rejected), Some(ThreadPhase::Blocked));
    assert_eq!(h.metrics().admission_rejected, 1);

    // Existing queued thread does not allocate another item.
    assert_eq!(
        h.handle(
            4,
            SchedulerCommand::RequestWake {
                thread_id: ready.clone(),
                wake: true,
            }
        )
        .expect("already queued"),
        CommandOutcome::Wake(WakeOutcome::AlreadyQueued)
    );
    assert_eq!(h.metrics().admission_rejected, 1);

    // RetryWait and RunningModel are not counted by the quota.
    let retrying = h.thread();
    h.register_root(&retrying, 100);
    h.handle(
        5,
        SchedulerCommand::ScheduleRetry {
            thread_id: retrying.clone(),
            next_attempt_at_ms: 999,
            error: "transient".to_owned(),
        },
    )
    .expect("retry not quota-limited");
    assert_eq!(h.scheduler.phase(&retrying), Some(ThreadPhase::RetryWait));
    assert_eq!(h.metrics().queues.retry_wait, 1);

    // Releasing the holder moves the queued thread to RunningModel, freeing one
    // queued-turn slot.
    h.slot_released(6, &holder);
    assert_eq!(h.scheduler.phase(&queued), Some(ThreadPhase::RunningModel));
    assert_eq!(
        h.wake(7, &rejected),
        CommandOutcome::Wake(WakeOutcome::Admitted)
    );
}

#[test]
fn wake_false_never_creates_queued_turn_even_when_quota_is_full() {
    let mut h = Harness::new(pool_config(1, vec![]).with_max_queued_turns(1));
    let a = h.thread();
    let b = h.thread();
    h.register_root(&a, 128);
    h.register_root(&b, 128);
    h.wake(1, &a);
    assert_eq!(h.metrics().queues.ready, 1);
    assert_eq!(
        h.handle(
            2,
            SchedulerCommand::RequestWake {
                thread_id: b.clone(),
                wake: false,
            }
        )
        .expect("wake false"),
        CommandOutcome::Wake(WakeOutcome::NotQueued)
    );
    assert_eq!(h.metrics().queues.ready, 1);
    assert_eq!(h.metrics().admission_rejected, 0);
    // A later normal wake is still rejected while quota is full.
    let error = h
        .handle(
            3,
            SchedulerCommand::RequestWake {
                thread_id: b.clone(),
                wake: true,
            },
        )
        .expect_err("quota");
    assert_eq!(error, SchedulerError::QuotaExceeded);
}

#[test]
fn quota_zero_rejects_every_new_ready_turn() {
    let mut h = Harness::new(pool_config(0, vec![]).with_max_queued_turns(0));
    let a = h.thread();
    h.register_root(&a, 128);
    let error = h
        .handle(
            1,
            SchedulerCommand::RequestWake {
                thread_id: a.clone(),
                wake: true,
            },
        )
        .expect_err("zero quota");
    assert_eq!(error, SchedulerError::QuotaExceeded);
    assert_eq!(h.metrics().admission_rejected, 1);
}

#[test]
fn quota_is_global_across_threads() {
    let mut h = Harness::new(pool_config(0, vec![]).with_max_queued_turns(3));
    let threads: Vec<ThreadId> = (0..4).map(|_| h.thread()).collect();
    for t in &threads {
        h.register_root(t, 128);
    }
    for t in &threads[..3] {
        h.wake(1, t);
    }
    let error = h
        .handle(
            2,
            SchedulerCommand::RequestWake {
                thread_id: threads[3].clone(),
                wake: true,
            },
        )
        .expect_err("fourth rejected");
    assert_eq!(error, SchedulerError::QuotaExceeded);
    assert_eq!(h.metrics().queues.ready, 3);
    assert_eq!(h.metrics().admission_rejected, 1);
}

#[test]
fn retry_wait_records_memory_state_without_sinks_or_dispatch() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let t = h.thread();
    h.register_root(&t, 128);
    h.handle(
        10,
        SchedulerCommand::ScheduleRetry {
            thread_id: t.clone(),
            next_attempt_at_ms: 500,
            error: "rate limited".to_owned(),
        },
    )
    .expect("schedule retry");
    let info = h.scheduler.retry_info(&t).expect("retry info");
    assert_eq!(info.attempt_count, 1);
    assert_eq!(info.last_error.as_deref(), Some("rate limited"));
    assert_eq!(info.next_attempt_at_ms, Some(500));
    assert_eq!(h.scheduler.phase(&t), Some(ThreadPhase::RetryWait));
    assert_eq!(h.scheduler.next_retry_deadline_ms(), Some(500));
    assert_eq!(h.metrics().retry_count, 1);
    assert_eq!(h.metrics().queues.retry_wait, 1);
    assert_eq!(h.metrics().slots.global.used, 0);
    assert!(h.dispatched().is_empty());
    assert!(h.wakes().is_empty());

    // Rescheduling updates attempt count, error, and deadline.
    h.handle(
        20,
        SchedulerCommand::ScheduleRetry {
            thread_id: t.clone(),
            next_attempt_at_ms: 400,
            error: "still limited".to_owned(),
        },
    )
    .expect("reschedule");
    let info = h.scheduler.retry_info(&t).expect("retry info");
    assert_eq!(info.attempt_count, 2);
    assert_eq!(info.last_error.as_deref(), Some("still limited"));
    assert_eq!(info.next_attempt_at_ms, Some(400));
    assert_eq!(h.scheduler.next_retry_deadline_ms(), Some(400));
    assert_eq!(h.metrics().retry_count, 2);
    assert_eq!(h.metrics().queues.retry_wait, 1);
}

#[test]
fn retry_due_promotes_in_deadline_then_wake_order_and_preserves_priority() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let a = h.thread();
    let b = h.thread();
    let c = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&a, 50);
    h.register_root(&b, 90);
    h.register_root(&c, 90);
    h.wake_and_request_slot(1, &holder, "m", "m");

    // a wakes before b, then both enter RetryWait with the same deadline 100.
    h.wake(1, &a);
    h.wake(2, &b);
    h.handle(
        1,
        SchedulerCommand::ScheduleRetry {
            thread_id: b.clone(),
            next_attempt_at_ms: 100,
            error: "b".to_owned(),
        },
    )
    .expect("b");
    h.handle(
        1,
        SchedulerCommand::ScheduleRetry {
            thread_id: a.clone(),
            next_attempt_at_ms: 100,
            error: "a".to_owned(),
        },
    )
    .expect("a");
    h.handle(
        1,
        SchedulerCommand::ScheduleRetry {
            thread_id: c.clone(),
            next_attempt_at_ms: 200,
            error: "c".to_owned(),
        },
    )
    .expect("c");

    h.handle(99, SchedulerCommand::RetryDue).expect("not due");
    assert_eq!(h.scheduler.phase(&a), Some(ThreadPhase::RetryWait));
    assert!(h.wakes().is_empty());

    h.handle(100, SchedulerCommand::RetryDue).expect("due");
    assert_eq!(h.scheduler.phase(&a), Some(ThreadPhase::Ready));
    assert_eq!(h.scheduler.phase(&b), Some(ThreadPhase::Ready));
    assert_eq!(h.scheduler.phase(&c), Some(ThreadPhase::RetryWait));
    assert_eq!(h.wakes(), vec![a.clone(), b.clone()]);
    assert_eq!(h.metrics().queues.ready, 2);
    assert_eq!(h.metrics().queues.retry_wait, 1);

    // Promoted items retain their original wake order and effective priority.
    h.handle(
        100,
        SchedulerCommand::RequestSlot {
            thread_id: b.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("b slot");
    h.handle(
        100,
        SchedulerCommand::RequestSlot {
            thread_id: a.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("a slot");
    // a (priority 50) was promoted before b (90) and outranks it anyway.
    h.slot_released(101, &holder);
    assert_eq!(h.dispatched(), vec![holder.clone(), a.clone()]);
    h.slot_released(102, &a);
    assert_eq!(h.dispatched(), vec![holder, a, b]);

    // c becomes due via tick alias.
    h.scheduler.tick(200);
    assert_eq!(h.scheduler.phase(&c), Some(ThreadPhase::Ready));
    assert_eq!(h.wakes().last(), Some(&c));
    assert_eq!(h.scheduler.next_retry_deadline_ms(), None);
}

#[test]
fn retry_equal_deadline_orders_by_original_wake_order() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let first = h.thread();
    let second = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&first, 100);
    h.register_root(&second, 100);
    h.wake_and_request_slot(1, &holder, "m", "m");

    // first gets an earlier wake sequence than second.
    h.handle(
        2,
        SchedulerCommand::RequestWake {
            thread_id: first.clone(),
            wake: true,
        },
    )
    .expect("first wake");
    h.handle(
        2,
        SchedulerCommand::RequestWake {
            thread_id: second.clone(),
            wake: true,
        },
    )
    .expect("second wake");
    // Both schedule retry at the same deadline; original wake order is retained.
    h.handle(
        2,
        SchedulerCommand::ScheduleRetry {
            thread_id: first.clone(),
            next_attempt_at_ms: 100,
            error: "e".to_owned(),
        },
    )
    .expect("first retry");
    h.handle(
        2,
        SchedulerCommand::ScheduleRetry {
            thread_id: second.clone(),
            next_attempt_at_ms: 100,
            error: "e".to_owned(),
        },
    )
    .expect("second retry");

    h.handle(100, SchedulerCommand::RetryDue).expect("due");
    assert_eq!(h.wakes(), vec![first.clone(), second.clone()]);
}

#[test]
fn retry_queue_is_unbounded_and_not_counted_against_quota_on_promotion() {
    let mut h = Harness::new(pool_config(1, vec![]).with_max_queued_turns(1));
    let ready = h.thread();
    let retry_a = h.thread();
    let retry_b = h.thread();
    h.register_root(&ready, 100);
    h.register_root(&retry_a, 100);
    h.register_root(&retry_b, 100);
    h.wake(1, &ready);

    // Quota is full, yet scheduling retries succeeds.
    for (thread, deadline) in [(&retry_a, 10), (&retry_b, 20)] {
        h.handle(
            2,
            SchedulerCommand::ScheduleRetry {
                thread_id: thread.clone(),
                next_attempt_at_ms: deadline,
                error: "retry".to_owned(),
            },
        )
        .expect("retry admitted");
    }
    assert_eq!(h.metrics().queues.retry_wait, 2);
    assert_eq!(h.metrics().queues.ready, 1);

    // Promotion due to retry is not rejected by the turn quota.
    h.handle(10, SchedulerCommand::RetryDue).expect("promote a");
    assert_eq!(h.scheduler.phase(&retry_a), Some(ThreadPhase::Ready));
    assert_eq!(h.metrics().queues.queued_for_slot, 0);
    assert_eq!(h.metrics().queues.ready, 2);
    assert_eq!(h.metrics().admission_rejected, 0);
    assert_eq!(h.metrics().retry_count, 2);
}

#[test]
fn retry_due_uses_recomputed_effective_priority_after_wait_edge_change() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let parent = h.thread();
    let child = h.thread();
    let competitor = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&parent, 10);
    h.register_child(&parent, &child, 100);
    h.register_root(&competitor, 50);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.handle(
        2,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: h.call(),
        },
    )
    .expect("wait");
    assert_eq!(h.scheduler.effective_priority(&child), Some(10));
    h.handle(
        2,
        SchedulerCommand::ScheduleRetry {
            thread_id: child.clone(),
            next_attempt_at_ms: 50,
            error: "e".to_owned(),
        },
    )
    .expect("retry");
    assert_eq!(
        h.scheduler.retry_info(&child).expect("info").attempt_count,
        1
    );

    // Remove the wait edge before due; child priority restores to 100 and
    // therefore ranks below competitor 50 when promoted.
    let call = h.scheduler.wait_call_ids(&parent, &child).expect("edge")[0].clone();
    h.handle(
        3,
        SchedulerCommand::EndWait {
            parent: parent.clone(),
            child: child.clone(),
            call_id: call,
        },
    )
    .expect("end wait");
    assert_eq!(h.scheduler.effective_priority(&child), Some(100));

    h.handle(50, SchedulerCommand::RetryDue).expect("due");
    h.handle(
        50,
        SchedulerCommand::RequestSlot {
            thread_id: child.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("child slot");
    h.wake_and_request_slot(50, &competitor, "m", "m");
    h.slot_released(51, &holder);
    assert_eq!(h.dispatched(), vec![holder.clone(), competitor.clone()]);
    h.slot_released(52, &competitor);
    assert_eq!(h.dispatched(), vec![holder, competitor, child]);
}

#[test]
fn wake_from_retry_wait_cancels_retry_and_starts_new_ready_turn() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let t = h.thread();
    h.register_root(&t, 128);
    h.handle(
        1,
        SchedulerCommand::ScheduleRetry {
            thread_id: t.clone(),
            next_attempt_at_ms: 500,
            error: "e".to_owned(),
        },
    )
    .expect("retry");
    assert_eq!(h.metrics().queues.retry_wait, 1);
    assert_eq!(h.wake(2, &t), CommandOutcome::Wake(WakeOutcome::Admitted));
    assert_eq!(h.scheduler.phase(&t), Some(ThreadPhase::Ready));
    assert_eq!(h.metrics().queues.retry_wait, 0);
    assert_eq!(h.scheduler.next_retry_deadline_ms(), None);
    let info = h.scheduler.retry_info(&t).expect("info");
    assert_eq!(info.attempt_count, 0);
    assert_eq!(info.last_error, None);
    assert_eq!(info.next_attempt_at_ms, None);
    // Old deadline tick does nothing because the retry was cancelled.
    h.handle(500, SchedulerCommand::RetryDue).expect("tick");
    assert_eq!(h.scheduler.phase(&t), Some(ThreadPhase::Ready));
    assert!(h.wakes().is_empty());
}

#[test]
fn retry_waiting_does_not_occupy_slot_and_slot_release_is_idempotent_after_retry() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let t = h.thread();
    let b = h.thread();
    h.register_root(&t, 128);
    h.register_root(&b, 128);
    h.wake_and_request_slot(1, &t, "m", "m");
    assert_eq!(h.metrics().slots.global.used, 1);
    // Thread reports retry wait before the slot release report arrives.
    h.handle(
        2,
        SchedulerCommand::ScheduleRetry {
            thread_id: t.clone(),
            next_attempt_at_ms: 100,
            error: "e".to_owned(),
        },
    )
    .expect("retry");
    assert_eq!(h.scheduler.phase(&t), Some(ThreadPhase::RetryWait));
    assert_eq!(h.metrics().slots.global.used, 1);
    h.wake_and_request_slot(3, &b, "m", "m");
    assert_eq!(h.dispatched(), vec![t.clone()]);
    // Actual driver return releases the slot; RetryWait state stays intact.
    h.slot_released(4, &t);
    assert_eq!(h.dispatched(), vec![t.clone(), b.clone()]);
    assert_eq!(h.scheduler.phase(&t), Some(ThreadPhase::RetryWait));
    assert_eq!(h.metrics().slots.global.used, 1);
    // Repeated release is idempotent.
    h.slot_released(5, &t);
    assert_eq!(h.metrics().slots.global.used, 1);
}

#[test]
fn metrics_queues_and_by_priority_are_nonzero_ascending() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let a = h.thread();
    let b = h.thread();
    let c = h.thread();
    let d = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&a, 100);
    h.register_root(&b, 100);
    h.register_root(&c, 30);
    h.register_root(&d, 200);
    h.wake_and_request_slot(1, &holder, "m", "m");
    h.wake_and_request_slot(2, &a, "m", "m");
    h.wake_and_request_slot(3, &b, "m", "m");
    h.wake(4, &c);
    let metrics = h.metrics();
    assert_eq!(metrics.queues.ready, 1);
    assert_eq!(metrics.queues.queued_for_slot, 2);
    assert_eq!(metrics.queues.retry_wait, 0);
    assert_eq!(metrics.queues.waiting_child, 0);
    assert_eq!(
        metrics
            .queues
            .by_priority
            .iter()
            .map(|entry| (entry.priority, entry.count))
            .collect::<Vec<_>>(),
        vec![(30, 1), (100, 2)]
    );
    // d remains blocked with no queue entry.
    assert_eq!(h.scheduler.phase(&d), Some(ThreadPhase::Blocked));
}

#[test]
fn metrics_waiting_child_counts_edges_and_threads_phase_counts_are_exclusive() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let parent = h.thread();
    let child1 = h.thread();
    let child2 = h.thread();
    h.register_root(&parent, 128);
    h.register_child(&parent, &child1, 150);
    h.register_child(&parent, &child2, 150);
    let c1 = h.call();
    let c2 = h.call();
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child1.clone(),
            call_id: c1,
        },
    )
    .expect("w1");
    h.handle(
        0,
        SchedulerCommand::BeginWait {
            parent: parent.clone(),
            child: child2.clone(),
            call_id: c2,
        },
    )
    .expect("w2");
    let metrics = h.metrics();
    assert_eq!(metrics.queues.waiting_child, 2);
    assert_eq!(metrics.threads.waiting_child, 1);
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(metrics.threads.running_tools, 0);
    assert_eq!(metrics.threads.blocked, 2);

    // Running model / tools / waiting / blocked summary claims every thread.
    let t_model = h.thread();
    let t_tools = h.thread();
    h.register_root(&t_model, 128);
    h.register_root(&t_tools, 128);
    h.wake_and_request_slot(1, &t_model, "m", "m");
    h.handle(
        2,
        SchedulerCommand::BeginTools {
            thread_id: t_tools.clone(),
        },
    )
    .expect("tools");
    let metrics = h.metrics();
    assert_eq!(metrics.threads.running_model, 1);
    assert_eq!(metrics.threads.running_tools, 1);
    assert_eq!(metrics.threads.waiting_child, 1);
    assert_eq!(metrics.threads.blocked, 2);
    assert_eq!(
        metrics.threads.running_model
            + metrics.threads.running_tools
            + metrics.threads.waiting_child
            + metrics.threads.blocked,
        5
    );
}

#[test]
fn metrics_internal_ephemeral_jobs_and_counters() {
    let mut h = Harness::new(pool_config(2, vec![("mock", "*", 1)]));
    let public = h.thread();
    let internal = h.thread();
    let ephemeral = h.thread();
    h.register_flagged(&public, 128, false, false);
    h.register_flagged(&internal, 128, true, false);
    h.register_flagged(&ephemeral, 128, true, true);
    let mut metrics = h.metrics();
    assert_eq!(metrics.threads.internal, 2);
    assert_eq!(metrics.threads.ephemeral, 1);
    assert_eq!(metrics.threads.blocked, 3);

    h.handle(
        1,
        SchedulerCommand::UpdateJobCounts {
            running: 3,
            backgrounded: 2,
        },
    )
    .expect("jobs");
    metrics = h.metrics();
    assert_eq!(metrics.jobs.running, 3);
    assert_eq!(metrics.jobs.backgrounded, 2);

    h.handle(
        2,
        SchedulerCommand::Interrupt {
            thread_id: public.clone(),
        },
    )
    .expect("interrupt");
    h.handle(
        3,
        SchedulerCommand::Cancel {
            thread_id: internal.clone(),
        },
    )
    .expect("cancel");
    // Idempotent interrupts/cancels do not double count.
    h.handle(
        5,
        SchedulerCommand::Cancel {
            thread_id: internal.clone(),
        },
    )
    .expect("cancel again");
    let unknown = h.thread();
    h.handle(
        6,
        SchedulerCommand::Interrupt {
            thread_id: unknown.clone(),
        },
    )
    .expect("unknown interrupt");
    h.handle(7, SchedulerCommand::Cancel { thread_id: unknown })
        .expect("unknown cancel");
    metrics = h.metrics();
    assert_eq!(metrics.interrupt_count, 1);
    assert_eq!(metrics.cancel_count, 1);
    assert_eq!(metrics.threads.internal, 1);
    assert_eq!(metrics.threads.ephemeral, 1);
}

#[test]
fn metrics_slots_include_all_pools_in_declared_order() {
    let h = Harness::new(pool_config(
        5,
        vec![("d1", "m1", 0), ("d2", "m2", 2), ("d3", "*", 1)],
    ));
    let metrics = h.metrics();
    assert_eq!(metrics.slots.global.used, 0);
    assert_eq!(metrics.slots.global.limit, 5);
    assert_eq!(metrics.slots.pools.len(), 3);
    assert_eq!(
        metrics
            .slots
            .pools
            .iter()
            .map(|pool| (
                pool.driver.as_str(),
                pool.model.as_str(),
                pool.used,
                pool.limit
            ))
            .collect::<Vec<_>>(),
        vec![("d1", "m1", 0, 0), ("d2", "m2", 0, 2), ("d3", "*", 0, 1),]
    );
}

#[test]
fn metrics_wait_ms_tracks_total_max_and_current_max_with_injected_clock() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let holder = h.thread();
    let a = h.thread();
    let b = h.thread();
    h.register_root(&holder, 1);
    h.register_root(&a, 100);
    h.register_root(&b, 100);
    h.wake_and_request_slot(100, &holder, "m", "m");
    // a queues at t=150; b queues at t=300.
    h.wake_and_request_slot(150, &a, "m", "m");
    h.wake_and_request_slot(300, &b, "m", "m");
    assert_eq!(h.metrics().wait_ms.total, 0);
    assert_eq!(h.metrics().wait_ms.max, 0);
    // Advance the injected clock through a command that does not dispatch.
    h.handle(400, SchedulerCommand::RetryDue).expect("tick");
    assert_eq!(h.metrics().wait_ms.current_max, 250);
    // Discharge a at t=500: waited 350ms.
    h.slot_released(500, &holder);
    let metrics = h.metrics();
    assert_eq!(metrics.wait_ms.total, 350);
    assert_eq!(metrics.wait_ms.max, 350);
    // b is still waiting since t=300; current_max = 200 at t=500.
    assert_eq!(metrics.wait_ms.current_max, 200);
    // Discharge b at t=600: waited 300ms, total 650, max 350.
    h.slot_released(600, &a);
    let metrics = h.metrics();
    assert_eq!(metrics.wait_ms.total, 650);
    assert_eq!(metrics.wait_ms.max, 350);
    assert_eq!(metrics.wait_ms.current_max, 0);
}

#[test]
fn next_retry_deadline_reflects_earliest_entry_and_removal() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let a = h.thread();
    let b = h.thread();
    h.register_root(&a, 128);
    h.register_root(&b, 128);
    assert_eq!(h.scheduler.next_retry_deadline_ms(), None);
    h.handle(
        0,
        SchedulerCommand::ScheduleRetry {
            thread_id: a.clone(),
            next_attempt_at_ms: 250,
            error: "a".to_owned(),
        },
    )
    .expect("a");
    h.handle(
        0,
        SchedulerCommand::ScheduleRetry {
            thread_id: b.clone(),
            next_attempt_at_ms: 100,
            error: "b".to_owned(),
        },
    )
    .expect("b");
    assert_eq!(h.scheduler.next_retry_deadline_ms(), Some(100));
    h.handle(
        0,
        SchedulerCommand::Cancel {
            thread_id: b.clone(),
        },
    )
    .expect("cancel b");
    assert_eq!(h.scheduler.next_retry_deadline_ms(), Some(250));
    h.scheduler.tick(250);
    assert_eq!(h.scheduler.next_retry_deadline_ms(), None);
}
