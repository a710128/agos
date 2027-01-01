//! Slot atomicity, model pool matching, and idempotent release tests.

mod support;

use agos_scheduler::{CommandOutcome, SchedulerCommand, SchedulerError, ThreadPhase, WakeOutcome};
use support::{Harness, pool_config};

#[test]
fn global_slot_limit_grants_at_most_limit_and_fifo_order() {
    let mut h = Harness::new(pool_config(2, vec![]));
    let a = h.thread();
    let b = h.thread();
    let c = h.thread();
    for t in [&a, &b, &c] {
        h.register_root(t, 128);
    }
    h.wake_and_request_slot(1, &a, "mock", "mock");
    h.wake_and_request_slot(2, &b, "mock", "mock");
    h.wake_and_request_slot(3, &c, "mock", "mock");

    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
    assert_eq!(h.scheduler.phase(&a), Some(ThreadPhase::RunningModel));
    assert_eq!(h.scheduler.phase(&b), Some(ThreadPhase::RunningModel));
    assert_eq!(h.scheduler.phase(&c), Some(ThreadPhase::QueuedForSlot));
    let metrics = h.metrics();
    assert_eq!(metrics.slots.global.used, 2);
    assert_eq!(metrics.slots.global.limit, 2);
    assert_eq!(metrics.queues.queued_for_slot, 1);

    h.slot_released(4, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone(), c.clone()]);
    assert_eq!(h.metrics().slots.global.used, 2);
}

#[test]
fn global_zero_means_unlimited() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let threads: Vec<_> = (0..5).map(|_| h.thread()).collect();
    for t in &threads {
        h.register_root(t, 128);
        h.wake_and_request_slot(1, t, "mock", "mock");
    }
    assert_eq!(h.dispatched().len(), 5);
    let metrics = h.metrics();
    assert_eq!(metrics.slots.global.used, 5);
    assert_eq!(metrics.slots.global.limit, 0);
}

#[test]
fn model_pool_ordered_first_match_with_literal_and_wildcard_rules() {
    let mut h = Harness::new(pool_config(
        0,
        vec![("mock", "fast", 1), ("mock*", "*", 2), ("*", "*", 3)],
    ));
    let t1 = h.thread();
    let t2 = h.thread();
    let t3 = h.thread();
    let t4 = h.thread();
    for t in [&t1, &t2, &t3, &t4] {
        h.register_root(t, 128);
    }
    h.wake_and_request_slot(1, &t1, "mock", "fast");
    // Matches "mock*"/"*" on the second rule, whose limit is 2.
    h.wake_and_request_slot(2, &t2, "mock", "slow");
    h.wake_and_request_slot(3, &t3, "mock", "other");
    // Matches the third rule, limit 3.
    h.wake_and_request_slot(4, &t4, "real", "model");

    assert_eq!(
        h.dispatched(),
        vec![t1.clone(), t2.clone(), t3.clone(), t4.clone()]
    );
    let metrics = h.metrics();
    assert_eq!(metrics.slots.pools.len(), 3);
    assert_eq!(metrics.slots.pools[0].driver, "mock");
    assert_eq!(metrics.slots.pools[0].model, "fast");
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[0].limit, 1);
    assert_eq!(metrics.slots.pools[1].used, 2);
    assert_eq!(metrics.slots.pools[1].limit, 2);
    assert_eq!(metrics.slots.pools[2].used, 1);
    assert_eq!(metrics.slots.pools[2].limit, 3);
}

#[test]
fn model_pool_first_match_wins_even_when_latest_rule_is_also_wildcard() {
    let mut h = Harness::new(pool_config(
        0,
        vec![("drv", "m1", 5), ("*", "*", 5), ("drv", "*", 5)],
    ));
    let a = h.thread();
    let b = h.thread();
    h.register_root(&a, 128);
    h.register_root(&b, 128);
    h.wake_and_request_slot(1, &a, "drv", "m1");
    h.wake_and_request_slot(2, &b, "drv", "m2");
    let metrics = h.metrics();
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[1].used, 1);
    assert_eq!(metrics.slots.pools[2].used, 0);
}

#[test]
fn unmatched_request_is_constrained_only_by_global_slots() {
    let mut h = Harness::new(pool_config(1, vec![("other", "other", 0)]));
    let a = h.thread();
    let b = h.thread();
    h.register_root(&a, 128);
    h.register_root(&b, 128);
    h.wake_and_request_slot(1, &a, "mock", "mock");
    h.wake_and_request_slot(2, &b, "mock", "mock");
    assert_eq!(h.dispatched(), vec![a.clone()]);
    let metrics = h.metrics();
    assert_eq!(metrics.slots.pools[0].used, 0);
    assert_eq!(metrics.slots.global.used, 1);
    h.slot_released(3, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
}

#[test]
fn pool_limited_candidate_is_skipped_and_keeps_queue_position() {
    let mut h = Harness::new(pool_config(2, vec![("drv", "limited", 1)]));
    let high1 = h.thread();
    let high2 = h.thread();
    let low = h.thread();
    h.register_root(&high1, 10);
    h.register_root(&high2, 20);
    h.register_root(&low, 30);

    h.wake_and_request_slot(1, &high1, "drv", "limited");
    h.wake_and_request_slot(2, &high2, "drv", "limited");
    h.wake_and_request_slot(3, &low, "other", "model");

    // high2 is blocked on the pool but a global slot is free, so the scan
    // skips it and dispatches the lower-priority unmatched candidate.
    assert_eq!(h.dispatched(), vec![high1.clone(), low.clone()]);
    assert_eq!(h.scheduler.phase(&high2), Some(ThreadPhase::QueuedForSlot));
    assert_eq!(h.metrics().queues.queued_for_slot, 1);

    h.slot_released(4, &high1);
    assert_eq!(
        h.dispatched(),
        vec![high1.clone(), low.clone(), high2.clone()]
    );
}

#[test]
fn global_slot_exhaustion_skips_all_and_preserves_order() {
    let mut h = Harness::new(pool_config(1, vec![]));
    let a = h.thread();
    let b = h.thread();
    let c = h.thread();
    for t in [&a, &b, &c] {
        h.register_root(t, 128);
    }
    h.wake_and_request_slot(1, &a, "m", "m");
    h.wake_and_request_slot(2, &b, "m", "m");
    h.wake_and_request_slot(3, &c, "m", "m");
    assert_eq!(h.dispatched(), vec![a.clone()]);
    h.slot_released(4, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
    h.slot_released(5, &b);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone(), c.clone()]);
}

#[test]
fn inv_mod_4_slot_released_is_idempotent_and_never_oversells() {
    // INV-MOD-4: slot release is idempotent and happens only after the driver
    // actually returns; repeated release reports must not free another slot.
    let mut h = Harness::new(pool_config(1, vec![("drv", "*", 1)]));
    let a = h.thread();
    let b = h.thread();
    let c = h.thread();
    for t in [&a, &b, &c] {
        h.register_root(t, 128);
    }
    h.wake_and_request_slot(1, &a, "drv", "m");
    h.wake_and_request_slot(2, &b, "drv", "m");
    h.wake_and_request_slot(3, &c, "drv", "m");
    assert_eq!(h.dispatched(), vec![a.clone()]);

    h.slot_released(4, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
    assert_eq!(h.metrics().slots.global.used, 1);
    assert_eq!(h.metrics().slots.pools[0].used, 1);

    // Duplicate release for an already released thread is a no-op.
    h.slot_released(5, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
    assert_eq!(h.metrics().slots.global.used, 1);
    assert_eq!(h.metrics().slots.pools[0].used, 1);

    // Release for a thread that never held a slot is also a no-op.
    h.slot_released(6, &c);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
    assert_eq!(h.metrics().slots.global.used, 1);
}

#[test]
fn inv_mod_4_interrupt_and_cancel_keep_slot_until_release_report() {
    // INV-MOD-4: interrupting/cancelling a running model request does not
    // release its slot early; only the real driver return releases it.
    let mut h = Harness::new(pool_config(1, vec![("drv", "*", 1)]));
    let a = h.thread();
    let b = h.thread();
    let c = h.thread();
    for t in [&a, &b, &c] {
        h.register_root(t, 128);
    }
    h.wake_and_request_slot(1, &a, "drv", "m");
    h.wake_and_request_slot(2, &b, "drv", "m");
    h.wake_and_request_slot(3, &c, "drv", "m");

    h.handle(
        4,
        SchedulerCommand::Interrupt {
            thread_id: a.clone(),
        },
    )
    .expect("interrupt a");
    assert_eq!(h.scheduler.phase(&a), Some(ThreadPhase::Blocked));
    assert_eq!(h.metrics().slots.global.used, 1);
    assert_eq!(h.dispatched(), vec![a.clone()]);

    h.slot_released(5, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);
    assert_eq!(h.metrics().slots.global.used, 1);

    h.handle(
        6,
        SchedulerCommand::Cancel {
            thread_id: b.clone(),
        },
    )
    .expect("cancel b");
    assert_eq!(h.scheduler.phase(&b), None);
    assert_eq!(h.metrics().slots.global.used, 1);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);

    h.slot_released(7, &b);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone(), c.clone()]);
    assert_eq!(h.metrics().slots.global.used, 1);
}

#[test]
fn same_thread_never_runs_two_model_requests_in_parallel() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let a = h.thread();
    let b = h.thread();
    h.register_root(&a, 128);
    h.register_root(&b, 128);
    h.wake_and_request_slot(1, &a, "m", "m");
    assert_eq!(h.dispatched(), vec![a.clone()]);

    // A second wake while the model call is running is rejected as busy.
    assert_eq!(h.wake(2, &a), CommandOutcome::Wake(WakeOutcome::Busy));

    // Interrupt clears the running-model entry but keeps the old allocation.
    h.handle(
        3,
        SchedulerCommand::Interrupt {
            thread_id: a.clone(),
        },
    )
    .expect("interrupt");
    assert_eq!(h.metrics().slots.global.used, 1);
    h.wake(4, &a);
    h.handle(
        4,
        SchedulerCommand::RequestSlot {
            thread_id: a.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("request slot again");
    // The new request stays queued because the previous allocation is still
    // outstanding for this same thread.
    assert_eq!(h.dispatched(), vec![a.clone()]);
    assert_eq!(h.scheduler.phase(&a), Some(ThreadPhase::QueuedForSlot));
    assert_eq!(h.metrics().slots.global.used, 1);

    // Meanwhile another thread is free to run.
    h.wake_and_request_slot(5, &b, "m", "m");
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone()]);

    h.slot_released(6, &a);
    assert_eq!(h.dispatched(), vec![a.clone(), b.clone(), a.clone()]);
    assert_eq!(h.metrics().slots.global.used, 2);
}

#[test]
fn request_slot_requires_ready_wake_entry() {
    let mut h = Harness::new(pool_config(0, vec![]));
    let a = h.thread();
    h.register_root(&a, 128);
    let error = h
        .handle(
            1,
            SchedulerCommand::RequestSlot {
                thread_id: a.clone(),
                driver: "m".to_owned(),
                model: "m".to_owned(),
            },
        )
        .expect_err("not ready");
    assert_eq!(error, SchedulerError::NotReady);
    h.wake(2, &a);
    h.handle(
        2,
        SchedulerCommand::RequestSlot {
            thread_id: a.clone(),
            driver: "m".to_owned(),
            model: "m".to_owned(),
        },
    )
    .expect("first request");
    let error = h
        .handle(
            3,
            SchedulerCommand::RequestSlot {
                thread_id: a.clone(),
                driver: "m".to_owned(),
                model: "m".to_owned(),
            },
        )
        .expect_err("already running");
    assert_eq!(error, SchedulerError::NotReady);
    assert_eq!(h.dispatched(), vec![a]);
}

#[test]
fn zero_limit_pool_is_unlimited_and_multiple_pools_count_separately() {
    let mut h = Harness::new(pool_config(0, vec![("a", "*", 0), ("b", "m", 1)]));
    let t1 = h.thread();
    let t2 = h.thread();
    let t3 = h.thread();
    h.register_root(&t1, 128);
    h.register_root(&t2, 128);
    h.register_root(&t3, 128);
    h.wake_and_request_slot(1, &t1, "a", "x");
    h.wake_and_request_slot(2, &t2, "a", "y");
    h.wake_and_request_slot(3, &t3, "b", "m");
    assert_eq!(h.dispatched().len(), 3);
    let metrics = h.metrics();
    assert_eq!(metrics.slots.pools[0].used, 2);
    assert_eq!(metrics.slots.pools[0].limit, 0);
    assert_eq!(metrics.slots.pools[1].used, 1);
    assert_eq!(metrics.slots.pools[1].limit, 1);
    assert_eq!(metrics.slots.global.used, 3);
}

#[test]
fn wildcard_pattern_matches_whole_string() {
    use agos_scheduler::model_pattern_matches;
    assert!(model_pattern_matches("mock", "mock"));
    assert!(!model_pattern_matches("mock", "mocked"));
    assert!(!model_pattern_matches("mock", "mock2"));
    assert!(model_pattern_matches("*", ""));
    assert!(model_pattern_matches("*", "anything"));
    assert!(model_pattern_matches("mock*", "mock"));
    assert!(model_pattern_matches("mock*", "mock-v2"));
    assert!(model_pattern_matches("mock*", "mocked-mock"));
    assert!(!model_pattern_matches("*mock", "mock-v1"));
    assert!(model_pattern_matches("*fast*", "veryfastmodel"));
    assert!(model_pattern_matches("a*b*c", "aXXbYYc"));
    assert!(!model_pattern_matches("a*b*c", "aXXbYY"));
    assert!(model_pattern_matches("", ""));
    assert!(!model_pattern_matches("", "x"));
    assert!(model_pattern_matches("**", "abc"));
    assert!(model_pattern_matches("mock?", "mock?"));
    assert!(!model_pattern_matches("mock?", "mockx"));
}
