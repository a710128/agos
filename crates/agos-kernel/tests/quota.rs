#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_scheduler::SchedulerConfig;
use agos_thread::{ExecutionPhase, GateDecision, PreResponseCtx};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use support::*;

struct GateState {
    entered: usize,
    permits: usize,
    open: bool,
}

struct GateInner {
    name: String,
    state: Mutex<GateState>,
    cv: Condvar,
}

struct GateDriver {
    inner: Arc<GateInner>,
}

impl GateDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(GateInner {
                name: "gate".to_owned(),
                state: Mutex::new(GateState {
                    entered: 0,
                    permits: 0,
                    open: false,
                }),
                cv: Condvar::new(),
            }),
        })
    }

    fn wait_entered(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.state.lock().unwrap();
        while state.entered < count {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self.inner.cv.wait_timeout(state, remaining).unwrap();
            state = guard;
        }
        true
    }

    fn release(&self, count: usize) {
        let mut state = self.inner.state.lock().unwrap();
        state.permits += count;
        self.inner.cv.notify_all();
    }

    fn open_all(&self) {
        let mut state = self.inner.state.lock().unwrap();
        state.open = true;
        self.inner.cv.notify_all();
    }

    fn entered(&self) -> usize {
        self.inner.state.lock().unwrap().entered
    }
}

impl ModelDriver for GateDriver {
    fn driver_name(&self) -> &str {
        &self.inner.name
    }

    fn model_name(&self) -> &str {
        &self.inner.name
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        Ok(Box::new(GateStream {
            driver: Arc::clone(&self.inner),
            cancellation: input.cancellation().clone(),
            entered: false,
            stage: 0,
        }))
    }
}

struct GateStream {
    driver: Arc<GateInner>,
    cancellation: CancellationToken,
    entered: bool,
    stage: u8,
}

impl ModelStream for GateStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if !self.entered {
            self.entered = true;
            self.driver.state.lock().unwrap().entered += 1;
            self.driver.cv.notify_all();
        }
        if self.stage == 0 {
            let mut state = self.driver.state.lock().unwrap();
            loop {
                if self.cancellation.is_cancelled() {
                    return Some(ModelEvent::Error(ModelError::cancelled()));
                }
                if state.open {
                    break;
                }
                if state.permits > 0 {
                    state.permits -= 1;
                    break;
                }
                let (guard, _) = self
                    .driver
                    .cv
                    .wait_timeout(state, Duration::from_millis(5))
                    .unwrap();
                state = guard;
            }
            drop(state);
            self.stage = 1;
            return Some(ModelEvent::TextDelta {
                delta: "ok".to_owned(),
            });
        }
        if self.stage == 1 {
            self.stage = 2;
            return Some(ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            });
        }
        None
    }
}

fn quota_ports(driver: Arc<dyn ModelDriver>) -> KernelPorts {
    new_memory_ports(
        driver,
        &manual_clock(),
        &deterministic_ids(),
        RuntimeHostConfig {
            scheduler: SchedulerConfig::new(1, Vec::new()).with_max_queued_turns(1),
            ..RuntimeHostConfig::default()
        },
    )
}

#[test]
fn quota_exceeded_rejects_new_turn_without_writing_events_and_allows_append_and_wake_false() {
    let driver = GateDriver::new();
    let kernel = assemble(
        quota_ports(Arc::clone(&driver) as Arc<dyn ModelDriver>),
        KernelHooks::default(),
    )
    .expect("assemble");
    let ids = deterministic_ids();
    let clock = manual_clock();
    let bot = kernel.create_bot(None, None).unwrap();
    let running = kernel.create_thread(&bot, None, None).unwrap();
    let queued = kernel.create_thread(&bot, None, None).unwrap();
    let rejected = kernel.create_thread(&bot, None, None).unwrap();

    // First thread consumes the only model slot and blocks in the driver.
    kernel
        .send(
            &running,
            make_user_item(&*ids, &clock, "run", Delivery::Steer, true),
        )
        .unwrap();
    assert!(driver.wait_entered(1, Duration::from_secs(5)));

    // Second thread takes the single queued-turn slot.
    kernel
        .send(
            &queued,
            make_user_item(&*ids, &clock, "queue", Delivery::Steer, true),
        )
        .unwrap();
    kernel.flush_storage().unwrap();
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.queues.queued_for_slot, 1);
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(metrics.admission_rejected, 0);

    // New wake=true turn is rejected before any inbox/message/event write.
    let counts_before = kernel.storage_counts().unwrap();
    let item = make_user_item(&*ids, &clock, "rejected", Delivery::Steer, true);
    let error = kernel.send(&rejected, item).unwrap_err();
    assert!(matches!(error, KernelError::QuotaExceeded));
    let thread = kernel.thread_handle(&rejected).unwrap();
    assert!(thread.pending_inbox().is_empty());
    assert_eq!(thread.execution_phase(), ExecutionPhase::Idle);
    let history = kernel
        .thread_history(&bot, &rejected, HistoryQuery::default())
        .unwrap();
    assert!(history.page.messages.is_empty());
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), counts_before);
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.admission_rejected, 1);
    assert_eq!(metrics.queues.queued_for_slot, 1);

    // wake=false sends never create a queue entry and are never rejected.
    kernel
        .send(
            &rejected,
            make_user_item(&*ids, &clock, "quiet", Delivery::Steer, false),
        )
        .unwrap();
    assert_eq!(kernel.inbox(&rejected).unwrap().len(), 1);
    assert_eq!(kernel.scheduler_metrics().unwrap().admission_rejected, 1);
    assert!(
        kernel
            .thread_history(&bot, &rejected, HistoryQuery::default())
            .unwrap()
            .page
            .messages
            .is_empty()
    );

    // Appending wake=true input to an already active/queued turn is allowed at quota.
    let extra = make_user_item(&*ids, &clock, "append", Delivery::Steer, true);
    let extra_id = extra.id.clone();
    kernel.send(&queued, extra).unwrap();
    assert!(
        kernel
            .inbox(&queued)
            .unwrap()
            .iter()
            .any(|entry| entry.id == extra_id)
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().admission_rejected, 1);
    // Release the running model; the queued thread is dispatched and frees quota.
    driver.release(1);
    let dispatched = wait_until(Duration::from_secs(5), || {
        driver.entered() >= 2
            && kernel
                .scheduler_metrics()
                .map(|m| m.queues.queued_for_slot == 0 && m.slots.global.used == 1)
                .unwrap_or(false)
    });
    assert!(
        dispatched,
        "queued thread did not dispatch after slot release"
    );
    kernel
        .send(
            &rejected,
            make_user_item(
                &*ids,
                &clock,
                "accepted-after-release",
                Delivery::Steer,
                true,
            ),
        )
        .unwrap();
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.queues.queued_for_slot, 1);
    assert_eq!(metrics.admission_rejected, 1);
    assert!(
        !kernel.inbox(&rejected).unwrap().is_empty()
            || thread.execution_phase() != ExecutionPhase::Idle
    );

    driver.open_all();
    let _ = kernel.wait_for_extension_idle(Duration::from_millis(200));
    kernel.shutdown().unwrap();
}

#[test]
fn quota_exceeded_with_gate_hook_probe_does_not_insert_ready_until_gate_passes() {
    // Exercise the ProbeAdmission path without inserting a Ready entry that
    // would violate gate-pending ready=0 semantics.
    struct PendingOnce {
        gate: Mutex<Option<GateId>>,
    }
    impl PreResponseGate for PendingOnce {
        fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
            let mut gate = self.gate.lock().unwrap();
            if gate.is_none() {
                let id = GateId::parse("gat_018f0000-0000-7000-8000-000000000001").unwrap();
                *gate = Some(id.clone());
                GateDecision::Pending(id)
            } else {
                GateDecision::Proceed
            }
        }
    }
    let driver = GateDriver::new();
    let gate = Arc::new(PendingOnce {
        gate: Mutex::new(None),
    });
    let hooks = KernelHooks::new()
        .with_pre_response_gates(vec![Arc::clone(&gate) as Arc<dyn PreResponseGate>]);
    let kernel = assemble(
        quota_ports(Arc::clone(&driver) as Arc<dyn ModelDriver>),
        hooks,
    )
    .expect("assemble");
    let ids = deterministic_ids();
    let clock = manual_clock();
    let bot = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot, None, None).unwrap();
    kernel
        .send(
            &thread,
            make_user_item(&*ids, &clock, "gated", Delivery::Steer, true),
        )
        .unwrap();
    assert_eq!(
        kernel.thread_handle(&thread).unwrap().execution_phase(),
        ExecutionPhase::GatePending
    );
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.queues.ready, 0);
    assert_eq!(metrics.queues.queued_for_slot, 0);
    // Complete gate so thread proceeds normally.
    if let Some(gate_id) = gate.gate.lock().unwrap().clone() {
        kernel
            .hook_host()
            .complete_turn_gate(&thread, &gate_id, agos_thread::GateOutcome::Ready)
            .unwrap();
    }
    assert!(driver.wait_entered(1, Duration::from_secs(5)));
    driver.open_all();
    let _ = kernel.wait_for_extension_idle(Duration::from_millis(200));
    kernel.shutdown().unwrap();
}

struct ProceedGate;

impl PreResponseGate for ProceedGate {
    fn prepare_turn(&self, _ctx: &PreResponseCtx, _host: &dyn ThreadHost) -> GateDecision {
        GateDecision::Proceed
    }
}

#[test]
fn quota_probe_path_rejects_without_events_when_gates_registered() {
    let driver = GateDriver::new();
    let hooks = KernelHooks::new()
        .with_pre_response_gates(vec![Arc::new(ProceedGate) as Arc<dyn PreResponseGate>]);
    let kernel = assemble(
        quota_ports(Arc::clone(&driver) as Arc<dyn ModelDriver>),
        hooks,
    )
    .expect("assemble");
    let ids = deterministic_ids();
    let clock = manual_clock();
    let bot = kernel.create_bot(None, None).unwrap();
    let running = kernel.create_thread(&bot, None, None).unwrap();
    let queued = kernel.create_thread(&bot, None, None).unwrap();
    let rejected = kernel.create_thread(&bot, None, None).unwrap();
    kernel
        .send(
            &running,
            make_user_item(&*ids, &clock, "run", Delivery::Steer, true),
        )
        .unwrap();
    assert!(driver.wait_entered(1, Duration::from_secs(5)));
    kernel
        .send(
            &queued,
            make_user_item(&*ids, &clock, "queue", Delivery::Steer, true),
        )
        .unwrap();
    kernel.flush_storage().unwrap();
    let counts = kernel.storage_counts().unwrap();
    let error = kernel
        .send(
            &rejected,
            make_user_item(&*ids, &clock, "rejected", Delivery::Steer, true),
        )
        .unwrap_err();
    assert!(matches!(error, KernelError::QuotaExceeded));
    assert!(kernel.inbox(&rejected).unwrap().is_empty());
    kernel.flush_storage().unwrap();
    assert_eq!(kernel.storage_counts().unwrap(), counts);
    assert_eq!(kernel.scheduler_metrics().unwrap().admission_rejected, 1);
    driver.open_all();
    let _ = kernel.wait_for_extension_idle(Duration::from_millis(200));
    kernel.shutdown().unwrap();
}
