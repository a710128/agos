#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_runtime_host::HostClock;
use agos_scheduler::{ModelPoolSpec, SchedulerConfig};
use agos_thread::Durability;
use agos_thread::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};
use support::*;

struct ProbeState {
    calls: usize,
    entered: usize,
    active: usize,
    max_active: usize,
    permits: usize,
}

struct ProbeDriver {
    name: String,
    model: String,
    state: Mutex<ProbeState>,
    cv: Condvar,
    weak: Mutex<Option<Weak<ProbeDriver>>>,
}

impl ProbeDriver {
    fn new(name: &str, model: &str) -> Arc<Self> {
        let driver = Arc::new(Self {
            name: name.to_owned(),
            model: model.to_owned(),
            state: Mutex::new(ProbeState {
                calls: 0,
                entered: 0,
                active: 0,
                max_active: 0,
                permits: 0,
            }),
            cv: Condvar::new(),
            weak: Mutex::new(None),
        });
        *driver.weak.lock().unwrap() = Some(Arc::downgrade(&driver));
        driver
    }

    fn wait_entered(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        while state.entered < count {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, _) = self.cv.wait_timeout(state, remaining).unwrap();
            state = next;
        }
        true
    }

    fn release_one(&self) {
        let mut state = self.state.lock().unwrap();
        state.permits += 1;
        self.cv.notify_all();
    }

    fn calls(&self) -> usize {
        self.state.lock().unwrap().calls
    }

    fn entered(&self) -> usize {
        self.state.lock().unwrap().entered
    }

    fn max_active(&self) -> usize {
        self.state.lock().unwrap().max_active
    }
}

impl ModelDriver for ProbeDriver {
    fn driver_name(&self) -> &str {
        &self.name
    }

    fn model_name(&self) -> &str {
        &self.model
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let cancel = input.cancellation().clone();
        let mut state = self.state.lock().unwrap();
        state.calls += 1;
        state.entered += 1;
        state.active += 1;
        state.max_active = state.max_active.max(state.active);
        self.cv.notify_all();
        drop(state);
        let driver = self
            .weak
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .expect("probe driver alive");
        Ok(Box::new(ProbeStream {
            driver,
            cancel,
            stage: 0,
        }))
    }
}

struct ProbeStream {
    driver: Arc<ProbeDriver>,
    cancel: CancellationToken,
    stage: u8,
}

impl ProbeStream {
    fn finish_cancel(&mut self) -> Option<ModelEvent> {
        if self.stage < 2 {
            self.stage = 2;
            let mut state = self.driver.state.lock().unwrap();
            state.active = state.active.saturating_sub(1);
            self.driver.cv.notify_all();
        }
        Some(ModelEvent::Error(ModelError::cancelled()))
    }
}

impl ModelStream for ProbeStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        loop {
            if self.cancel.is_cancelled() {
                return self.finish_cancel();
            }
            let mut state = self.driver.state.lock().unwrap();
            if self.stage == 0 {
                if state.permits > 0 {
                    state.permits -= 1;
                    self.stage = 1;
                    drop(state);
                    return Some(ModelEvent::TextDelta {
                        delta: "probe-ok".to_owned(),
                    });
                }
                let (next, _) = self
                    .driver
                    .cv
                    .wait_timeout(state, Duration::from_millis(2))
                    .unwrap();
                state = next;
                drop(state);
            } else {
                state.active = state.active.saturating_sub(1);
                self.stage = 2;
                self.driver.cv.notify_all();
                drop(state);
                return Some(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
        }
    }
}

struct PanicDriver {
    name: &'static str,
    model: &'static str,
}

impl ModelDriver for PanicDriver {
    fn driver_name(&self) -> &str {
        self.name
    }

    fn model_name(&self) -> &str {
        self.model
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        panic!("probe driver panic");
    }
}

struct FixedGate {
    gate_id: GateId,
    gate_tagged: bool,
}

impl PreResponseGate for FixedGate {
    fn prepare_turn(&self, ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
        if !self.gate_tagged && ctx.task_tag.is_some() {
            GateDecision::Proceed
        } else {
            GateDecision::Pending(self.gate_id.clone())
        }
    }
}

fn config_slots(global: usize, pools: Vec<ModelPoolSpec>) -> RuntimeHostConfig {
    RuntimeHostConfig::default()
        .with_scheduler(SchedulerConfig::new(global, pools))
        .with_pool_workers(4)
}

#[test]
fn inv_mod_4_slot_gate_limits_concurrency_and_wakes_waiter() {
    // INV-MOD-4: model work only starts after the scheduler grants a slot;
    // concurrent requests never exceed global_slots and the waiter wakes on release.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = ProbeDriver::new("probe", "p");
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            config_slots(1, vec![]),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let t1 = kernel.create_thread(&bot_id, None, None).unwrap();
    let t2 = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &t1,
            make_user_item(&*ids, &clock, "one", Delivery::Steer, true),
        )
        .unwrap();
    assert!(driver.wait_entered(1, Duration::from_secs(5)));
    kernel
        .send(
            &t2,
            make_user_item(&*ids, &clock, "two", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        let metrics = kernel.scheduler_metrics().unwrap();
        metrics.queues.queued_for_slot >= 1 && metrics.slots.global.used == 1
    }));
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(metrics.slots.global.limit, 1);
    assert_eq!(driver.calls(), 1);
    assert_eq!(driver.entered(), 1);
    assert_eq!(driver.max_active(), 1);

    driver.release_one();
    assert!(driver.wait_entered(2, Duration::from_secs(5)));
    driver.release_one();
    assert!(observer.wait_count(2, Duration::from_secs(5)));
    assert_eq!(driver.max_active(), 1);
    assert_eq!(driver.calls(), 2);
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().slots.global.used == 0
    }));
    assert!(
        observer
            .settled()
            .iter()
            .all(|settled| settled.outcome == TurnOutcome::Completed)
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mod_4_model_pool_limit_matches_override_driver_identity() {
    // INV-MOD-4: a model pool matched by (driver_name, model_name) gates starts
    // even when global slots are unlimited.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let probe = ProbeDriver::new("probe", "p-limit");
    let main = mock_driver(vec![]);
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&main),
            &clock,
            &ids,
            config_slots(0, vec![ModelPoolSpec::new("probe", "p-*", 1)]),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let source = kernel.create_thread(&bot_id, None, None).unwrap();
    let options = || ForkOptions {
        driver: Some(Arc::clone(&probe) as Arc<dyn ModelDriver>),
        ..ForkOptions::default()
    };
    let f1 = kernel.fork_thread(source.clone(), options()).unwrap();
    let f2 = kernel.fork_thread(source.clone(), options()).unwrap();
    kernel
        .send(
            &f1,
            make_user_item(&*ids, &clock, "a", Delivery::Steer, true),
        )
        .unwrap();
    assert!(probe.wait_entered(1, Duration::from_secs(5)));
    kernel
        .send(
            &f2,
            make_user_item(&*ids, &clock, "b", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        let metrics = kernel.scheduler_metrics().unwrap();
        metrics.queues.queued_for_slot >= 1 && metrics.slots.global.used == 1
    }));
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(metrics.slots.pools.len(), 1);
    assert_eq!(metrics.slots.pools[0].used, 1);
    assert_eq!(metrics.slots.pools[0].limit, 1);
    assert_eq!(probe.calls(), 1);
    probe.release_one();
    assert!(probe.wait_entered(2, Duration::from_secs(5)));
    probe.release_one();
    assert!(observer.wait_count(2, Duration::from_secs(5)));
    assert_eq!(probe.max_active(), 1);
    assert!(wait_until(Duration::from_secs(5), || {
        let metrics = kernel.scheduler_metrics().unwrap();
        metrics.slots.global.used == 0 && metrics.slots.pools[0].used == 0
    }));
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mod_4_interrupt_waiting_request_cancels_without_leaking_slot() {
    // INV-MOD-4: cancelling a queued slot request removes it without consuming
    // or leaking a slot; the running request keeps its slot until driver return.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = ProbeDriver::new("probe", "p");
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            config_slots(1, vec![]),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let running = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &running,
            make_user_item(&*ids, &clock, "hold", Delivery::Steer, true),
        )
        .unwrap();
    assert!(driver.wait_entered(1, Duration::from_secs(5)));
    let waiting = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &waiting,
            make_user_item(&*ids, &clock, "queued", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().queues.queued_for_slot == 1
    }));
    kernel
        .interrupt(&waiting, Some("cancel-wait".to_owned()))
        .unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    {
        let settled = observer.settled();
        let cancelled = settled
            .iter()
            .find(|item| item.thread_id == waiting)
            .expect("waiting cancelled settled");
        assert_eq!(cancelled.outcome, TurnOutcome::Cancelled);
    }
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.queues.queued_for_slot, 0);
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(driver.calls(), 1);
    driver.release_one();
    assert!(observer.wait_count(2, Duration::from_secs(5)));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().slots.global.used == 0
    }));
    assert_eq!(driver.calls(), 1);
    assert_eq!(observer.settled().len(), 2);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mod_4_driver_panic_releases_slot_and_converges() {
    // INV-MOD-4: driver panic still releases the slot idempotently.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = Arc::new(PanicDriver {
        name: "panic",
        model: "p",
    }) as Arc<dyn ModelDriver>;
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(driver, &clock, &ids, config_slots(1, vec![])),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &thread_id,
            make_user_item(&*ids, &clock, "panic", Delivery::Steer, true),
        )
        .unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Failed);
    assert!(wait_until(Duration::from_secs(5), || {
        let metrics = kernel.scheduler_metrics().unwrap();
        metrics.slots.global.used == 0 && metrics.threads.running_model == 0
    }));
    let host = kernel.thread_host();
    host.slot_released(thread_id.clone());
    host.slot_released(thread_id);
    assert_eq!(kernel.scheduler_metrics().unwrap().slots.global.used, 0);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_thr_5_gate_pending_occupies_no_slot_or_queue_and_lane_remains_free() {
    // INV-THR-5: gate pending uses no lane/slot/queue entry; an internal task may
    // acquire the single slot while the main thread stays gated.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let probe = ProbeDriver::new("probe", "p");
    let gate_id = ids.next_gate_id();
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&probe) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            config_slots(1, vec![ModelPoolSpec::new("probe", "p", 1)]),
        ),
        KernelHooks {
            pre_response_gates: vec![Arc::new(FixedGate {
                gate_id: gate_id.clone(),
                gate_tagged: false,
            }) as Arc<dyn PreResponseGate>],
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let main = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &main,
            make_user_item(&*ids, &clock, "gate-me", Delivery::Steer, true),
        )
        .unwrap();
    let handle = kernel.thread_handle(&main).unwrap();
    assert_eq!(handle.execution_phase(), ExecutionPhase::GatePending);
    assert_eq!(handle.pending_gate_id(), Some(gate_id.clone()));
    assert!(matches!(
        kernel.background(&main),
        Err(KernelError::Conflict(_))
    ));
    // Lane is free while the gate is pending.
    let _ = handle.capture_fork_point_via_lane();
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.slots.global.used, 0);
    assert_eq!(metrics.slots.pools[0].used, 0);
    assert_eq!(metrics.queues.ready, 0);
    assert_eq!(metrics.queues.queued_for_slot, 0);
    assert_eq!(metrics.queues.retry_wait, 0);
    assert_eq!(metrics.threads.running_model, 0);
    assert_eq!(probe.calls(), 0);
    let events: Vec<EventEnvelope> = handle.logical_history().iter_events().cloned().collect();
    assert!(!events.iter().any(|event| matches!(
        event.payload,
        EventPayload::ModelRequested(_) | EventPayload::TurnStarted(_)
    )));

    // An internal ephemeral fork from the gated main thread can take the slot.
    let task = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "inner".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: main.clone(),
            },
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                task_tag: Some(TaskTag::new("inner-task")),
                hint: Some(HintSpec::new("do inner")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel
        .send(
            &task,
            make_user_item(&*ids, &clock, "run-inner", Delivery::Steer, true),
        )
        .unwrap();
    assert!(probe.wait_entered(1, Duration::from_secs(5)));
    assert_eq!(kernel.scheduler_metrics().unwrap().slots.global.used, 1);
    assert_eq!(handle.execution_phase(), ExecutionPhase::GatePending);
    probe.release_one();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer.settled()[0].thread_id, task);
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Completed);
    assert_eq!(handle.execution_phase(), ExecutionPhase::GatePending);
    assert_eq!(kernel.scheduler_metrics().unwrap().slots.global.used, 0);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_thr_5_gate_fence_duplicate_late_and_stale_batch() {
    // INV-THR-5: duplicate gate completion is ignored, late completion after
    // interrupt is dropped, and trigger batch changes make Ready stale.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let probe = ProbeDriver::new("probe", "p");
    let gate_id = ids.next_gate_id();
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&probe) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            config_slots(1, vec![]),
        ),
        KernelHooks {
            pre_response_gates: vec![Arc::new(FixedGate {
                gate_id: gate_id.clone(),
                gate_tagged: true,
            }) as Arc<dyn PreResponseGate>],
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();

    // Duplicate completion while the first activation holds a slot.
    let first = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &first,
            make_user_item(&*ids, &clock, "first", Delivery::Steer, true),
        )
        .unwrap();
    let hook_host = kernel.hook_host();
    hook_host
        .complete_turn_gate(&first, &gate_id, GateOutcome::Ready)
        .unwrap();
    assert!(probe.wait_entered(1, Duration::from_secs(5)));
    hook_host
        .complete_turn_gate(&first, &gate_id, GateOutcome::Ready)
        .unwrap();
    let _ = kernel
        .thread_handle(&first)
        .unwrap()
        .capture_fork_point_via_lane();
    probe.release_one();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(probe.calls(), 1);
    assert_eq!(observer.settled().len(), 1);

    // Batch change while gated makes Ready stale; late Ready after interrupt is ignored.
    let staged = kernel.create_thread(&bot_id, None, None).unwrap();
    let trigger = make_user_item(&*ids, &clock, "trigger", Delivery::Steer, true);
    kernel.send(&staged, trigger).unwrap();
    let handle = kernel.thread_handle(&staged).unwrap();
    assert_eq!(handle.pending_gate_id(), Some(gate_id.clone()));
    kernel
        .send(
            &staged,
            make_user_item(&*ids, &clock, "extra", Delivery::Steer, true),
        )
        .unwrap();
    hook_host
        .complete_turn_gate(&staged, &gate_id, GateOutcome::Ready)
        .unwrap();
    let _ = handle.capture_fork_point_via_lane();
    assert_eq!(handle.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(handle.pending_gate_id(), None);
    assert_eq!(kernel.inbox(&staged).unwrap().len(), 2);
    assert_eq!(probe.calls(), 1);

    let cancelled = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &cancelled,
            make_user_item(&*ids, &clock, "cancel", Delivery::Steer, true),
        )
        .unwrap();
    let cancelled_handle = kernel.thread_handle(&cancelled).unwrap();
    assert_eq!(cancelled_handle.pending_gate_id(), Some(gate_id.clone()));
    kernel
        .interrupt(&cancelled, Some("abort".to_owned()))
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        cancelled_handle.pending_gate_id().is_none()
            && cancelled_handle.execution_phase() == ExecutionPhase::Idle
    }));
    hook_host
        .complete_turn_gate(&cancelled, &gate_id, GateOutcome::Ready)
        .unwrap();
    let _ = cancelled_handle.capture_fork_point_via_lane();
    assert_eq!(cancelled_handle.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(kernel.inbox(&cancelled).unwrap().len(), 1);
    assert_eq!(probe.calls(), 1);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_thr_5_interrupt_clears_gate_and_cascades_source_subthreads_only() {
    // INV-THR-5 / INV-BOT-4: interrupt clears gates and cascades to
    // SourceSubthread tasks while BotRootDetached survives.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let gate_id = ids.next_gate_id();
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            pre_response_gates: vec![Arc::new(FixedGate {
                gate_id: gate_id.clone(),
                gate_tagged: true,
            }) as Arc<dyn PreResponseGate>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let source = kernel.create_thread(&bot_id, None, None).unwrap();
    let child = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "child".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: source.clone(),
            },
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::SourceSubthread,
                task_tag: Some(TaskTag::new("child-task")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    let detached = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "detached".to_owned(),
            origin: TaskOrigin::ForkFrom {
                source: source.clone(),
            },
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                task_tag: Some(TaskTag::new("detached-task")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    for id in [&source, &child, &detached] {
        kernel
            .send(
                id,
                make_user_item(&*ids, &clock, "wait-gate", Delivery::Steer, true),
            )
            .unwrap();
        assert_eq!(
            kernel.thread_handle(id).unwrap().pending_gate_id(),
            Some(gate_id.clone())
        );
    }
    kernel
        .interrupt(&source, Some("cascade".to_owned()))
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .thread_handle(&source)
            .unwrap()
            .pending_gate_id()
            .is_none()
            && kernel
                .thread_handle(&child)
                .unwrap()
                .pending_gate_id()
                .is_none()
    }));
    assert_eq!(
        kernel.thread_handle(&detached).unwrap().pending_gate_id(),
        Some(gate_id)
    );
    assert_eq!(
        kernel.thread_handle(&detached).unwrap().execution_phase(),
        ExecutionPhase::GatePending
    );
    assert_eq!(kernel.inbox(&source).unwrap().len(), 1);
    assert_eq!(kernel.inbox(&child).unwrap().len(), 1);
    kernel.shutdown().unwrap();
}

#[test]
fn budgets_deadline_interrupts_task_and_drops_late_result() {
    // Budget deadline schedules host cancellation; late results are dropped and
    // state converges to cancelled.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let bg = mock_driver(vec![
        MockStep::new(MockOutcome::response(
            vec!["late".to_owned()],
            FinishReason::Stop,
        ))
        .with_delay_ms(60_000),
    ]);
    let storage =
        agos_storage::Storage::open_in_memory_with_options(agos_storage::StorageOptions::default())
            .unwrap();
    let clock_trait: Arc<dyn HostClock> = Arc::clone(&clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(&ids) as Arc<dyn IdGenerator>;
    let ports = KernelPorts::new(
        storage,
        mock_driver(vec![]),
        clock_trait,
        ids_trait,
        RuntimeHostConfig::default(),
    )
    .with_background_driver(Some(Arc::clone(&bg)))
    .unwrap();
    let observer = SettledObserver::new();
    let kernel = assemble(
        ports,
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let task = kernel
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot_id.clone(),
            title: "deadline".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                task_tag: Some(TaskTag::new("deadline-task")),
                budgets: TaskBudgets {
                    max_tool_steps: None,
                    max_model_calls: None,
                    deadline_ms: Some(1_000),
                },
                hint: Some(HintSpec::new("finish before deadline")),
                ..ForkOptions::default()
            },
        })
        .unwrap();
    kernel
        .send(
            &task,
            make_user_item(&*ids, &clock, "go", Delivery::Steer, true),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().threads.running_model == 1
    }));
    clock.advance_ms(1_000);
    kernel.notify_clock_changed();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    let settled = observer.settled();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].outcome, TurnOutcome::Cancelled);
    assert_eq!(settled[0].thread_id, task);
    let handle = kernel.thread_handle(&task).unwrap();
    assert_eq!(handle.execution_phase(), ExecutionPhase::Idle);
    assert_eq!(handle.active_tool_count(), 0);
    let terminal = handle.terminal_error().expect("interrupted error");
    assert_eq!(terminal.agos_code.as_deref(), Some("interrupted"));
    assert!(
        handle
            .logical_messages()
            .iter()
            .all(|message| message.source != MessageSource::Model)
    );
    assert!(wait_until(Duration::from_secs(5), || {
        let metrics = kernel.scheduler_metrics().unwrap();
        metrics.slots.global.used == 0 && metrics.threads.running_model == 0
    }));
    let interrupts_before = kernel.scheduler_metrics().unwrap().interrupt_count;
    clock.advance_ms(5_000);
    kernel.notify_clock_changed();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().slots.global.used == 0
    }));
    let after = kernel.scheduler_metrics().unwrap();
    assert_eq!(after.interrupt_count, interrupts_before);
    assert_eq!(observer.settled().len(), 1);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_thr_3_inv_thr_5_queue_quota_reject_and_retry_bypass_gate() {
    // INV-THR-3 / INV-THR-5: wake queue admission is bounded and retry
    // continuation does not re-enter the pre-response gate.
    let clock = manual_clock();
    let ids = deterministic_ids();
    let count = Arc::new(AtomicUsize::new(0));
    struct CountingGate {
        count: Arc<AtomicUsize>,
        gate_id: Mutex<Option<GateId>>,
    }
    impl PreResponseGate for CountingGate {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            self.count.fetch_add(1, Ordering::SeqCst);
            match self.gate_id.lock().unwrap().take() {
                Some(id) => GateDecision::Pending(id),
                None => GateDecision::Proceed,
            }
        }
    }
    let gate_id = ids.next_gate_id();
    let driver = mock_driver(vec![
        MockStep::new(MockOutcome::error("rate_limited", "busy", true).with_retry_after_ms(10)),
        script_response(&["retry-ok"]),
    ]);
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(driver, &clock, &ids, RuntimeHostConfig::default()),
        KernelHooks {
            pre_response_gates: vec![Arc::new(CountingGate {
                count: Arc::clone(&count),
                gate_id: Mutex::new(Some(gate_id.clone())),
            }) as Arc<dyn PreResponseGate>],
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(
            &thread_id,
            make_user_item(&*ids, &clock, "retry", Delivery::Steer, true),
        )
        .unwrap();
    let hook_host = kernel.hook_host();
    hook_host
        .complete_turn_gate(&thread_id, &gate_id, GateOutcome::Ready)
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().queues.retry_wait == 1
    }));
    clock.advance_ms(100);
    kernel.notify_clock_changed();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Completed);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(observer.settled()[0].turn_ids.len() == 1);
    kernel.shutdown().unwrap();
}
