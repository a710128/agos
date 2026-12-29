//! Deterministic fake tool controller and gates for M2 kernel tests.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/kernel.md

use agos_model::CancellationToken;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// Result of waiting on a controllable fake gate/job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GateWait {
    Released,
    Failed(String),
    Cancelled,
}

enum GateState {
    Pending,
    Released,
    Failed(String),
}

pub(crate) struct Gate {
    state: Mutex<GateState>,
    cv: Condvar,
}

impl Gate {
    fn new(state: GateState) -> Self {
        Self {
            state: Mutex::new(state),
            cv: Condvar::new(),
        }
    }

    fn release(&self) {
        let mut state = lock(&self.state);
        if matches!(*state, GateState::Pending) {
            *state = GateState::Released;
        }
        self.cv.notify_all();
    }

    fn fail(&self, message: String) {
        let mut state = lock(&self.state);
        if matches!(*state, GateState::Pending) {
            *state = GateState::Failed(message);
        }
        self.cv.notify_all();
    }

    fn wait(&self, cancellation: &CancellationToken) -> GateWait {
        let mut state = lock(&self.state);
        loop {
            match &*state {
                GateState::Released => return GateWait::Released,
                GateState::Failed(message) => return GateWait::Failed(message.clone()),
                GateState::Pending => {}
            }
            if cancellation.is_cancelled() {
                return GateWait::Cancelled;
            }
            let (next, _) = self
                .cv
                .wait_timeout(state, Duration::from_millis(5))
                .unwrap_or_else(PoisonError::into_inner);
            state = next;
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Test controller for deterministic fake gate and fake shell job coordination.
#[derive(Clone, Default)]
pub struct FakeToolController {
    inner: Arc<Mutex<HashMap<String, Arc<Gate>>>>,
}

impl FakeToolController {
    /// Create an empty controller.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn gate(&self, key: &str) -> Arc<Gate> {
        let mut gates = lock(&self.inner);
        Arc::clone(
            gates
                .entry(key.to_owned())
                .or_insert_with(|| Arc::new(Gate::new(GateState::Pending))),
        )
    }

    fn release_key(&self, key: &str) {
        let gate = self.gate(key);
        gate.release();
    }

    fn fail_key(&self, key: &str, message: String) {
        let gate = self.gate(key);
        gate.fail(message);
    }

    /// Release a blocking `fake_gate` identified by gate id (or call id).
    pub fn release_gate(&self, id: &str) -> bool {
        self.release_key(id);
        true
    }

    /// Complete a blocking `fake_gate` with a tool-level failure.
    pub fn fail_gate(&self, id: &str, message: impl Into<String>) -> bool {
        self.fail_key(id, message.into());
        true
    }

    /// Release a blocking backgroundable fake job identified by job/call/gate id.
    pub fn release_job(&self, id: &str) -> bool {
        self.release_key(id);
        true
    }

    /// Fail a blocking backgroundable fake job identified by job/call/gate id.
    pub fn fail_job(&self, id: &str, message: impl Into<String>) -> bool {
        self.fail_key(id, message.into());
        true
    }

    /// Alias for [`FakeToolController::release_gate`]/`release_job`.
    pub fn release(&self, id: &str) -> bool {
        self.release_key(id);
        true
    }

    /// Alias for [`FakeToolController::fail_gate`]/`fail_job`.
    pub fn fail(&self, id: &str, message: impl Into<String>) -> bool {
        self.fail_key(id, message.into());
        true
    }

    /// Release every currently known gate/job block.
    pub fn release_all(&self) {
        let gates: Vec<Arc<Gate>> = lock(&self.inner).values().cloned().collect();
        for gate in gates {
            gate.release();
        }
    }

    /// Fail every currently known gate/job block with `message`.
    pub fn fail_all(&self, message: impl Into<String>) {
        let message = message.into();
        let gates: Vec<Arc<Gate>> = lock(&self.inner).values().cloned().collect();
        for gate in gates {
            gate.fail(message.clone());
        }
    }
}

pub(crate) fn wait_gate(gate: &Gate, cancellation: &CancellationToken) -> GateWait {
    gate.wait(cancellation)
}
