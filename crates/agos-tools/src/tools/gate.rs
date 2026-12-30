//! Controllable in-process gate primitives used by test-support tools and Jobs.
//!
//! Spec: docs/architecture/tools.md
//!
//! Gates use only standard synchronization primitives and never spawn or poll
//! an OS timer thread. Cancellation is observed cooperatively through the
//! injected [`CancellationToken`].

#![cfg_attr(not(feature = "test-support"), allow(dead_code))]

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use agos_model::CancellationToken;

/// Result of waiting on a controllable gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GateWait {
    /// Gate was released.
    Released,
    /// Gate was failed with a message.
    Failed(String),
    /// Wait was cancelled.
    Cancelled,
}

enum GateState {
    Pending,
    Released,
    Failed(String),
}

/// One controllable gate state.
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

    pub(crate) fn release(&self) {
        let mut state = lock(&self.state);
        if matches!(*state, GateState::Pending) {
            *state = GateState::Released;
        }
        self.cv.notify_all();
    }

    pub(crate) fn fail(&self, message: String) {
        let mut state = lock(&self.state);
        if matches!(*state, GateState::Pending) {
            *state = GateState::Failed(message);
        }
        self.cv.notify_all();
    }

    pub(crate) fn wait(&self, cancellation: &CancellationToken) -> GateWait {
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

/// Shared controllable gate registry (used by test-support tools/Jobs).
#[derive(Clone, Default)]
pub(crate) struct GateController {
    inner: Arc<Mutex<HashMap<String, Arc<Gate>>>>,
}

impl GateController {
    pub(crate) fn new() -> Self {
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

    pub(crate) fn release(&self, key: &str) {
        self.gate(key).release();
    }

    pub(crate) fn fail(&self, key: &str, message: String) {
        self.gate(key).fail(message);
    }

    pub(crate) fn release_all(&self) {
        let gates: Vec<Arc<Gate>> = lock(&self.inner).values().cloned().collect();
        for gate in gates {
            gate.release();
        }
    }

    pub(crate) fn fail_all(&self, message: &str) {
        let gates: Vec<Arc<Gate>> = lock(&self.inner).values().cloned().collect();
        for gate in gates {
            gate.fail(message.to_owned());
        }
    }
}

/// Wait on a gate until released, failed, or cancelled.
pub(crate) fn wait_gate(gate: &Gate, cancellation: &CancellationToken) -> GateWait {
    gate.wait(cancellation)
}
