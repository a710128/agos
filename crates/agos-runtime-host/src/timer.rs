//! Single global timer thread with cancelable deadlines.
//!
//! Spec: docs/architecture/scheduler.md

use crate::clock::HostClock;
use crate::pool::ExecutionPool;
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Maximum single timed wait slice for very distant deadlines.
const MAX_WAIT_SLICE_MS: u64 = 3_600_000;

/// Error returned when scheduling on a closed timer service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerError {
    /// The timer service has been shut down.
    Shutdown,
}

impl std::fmt::Display for TimerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("timer service is shut down")
    }
}

impl std::error::Error for TimerError {}

/// Cancelable token returned by [`TimerService::schedule_at`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TimerToken {
    id: u64,
}

type TimerCallback = Box<dyn FnOnce() + Send + 'static>;

struct TimerEntry {
    at_ms: u64,
    callback: TimerCallback,
}

struct TimerState {
    entries: BTreeMap<u64, TimerEntry>,
    next_id: u64,
    accepting: bool,
}

struct TimerShared {
    clock: Arc<dyn HostClock>,
    executor: Arc<ExecutionPool>,
    state: Mutex<TimerState>,
    wake: Condvar,
}

/// Process-level time-based event trigger service.
///
/// One thread waits on a condition variable until the nearest deadline; there
/// is no periodic polling. Fired callbacks are handed to the shared execution
/// pool so a blocking callback never stalls the timer thread. A manual clock
/// can be paired with [`TimerService::notify_time_changed`] for deterministic
/// tests.
pub struct TimerService {
    shared: Arc<TimerShared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl TimerService {
    /// Start the single timer thread using the injected clock and executor.
    pub fn new(clock: Arc<dyn HostClock>, executor: Arc<ExecutionPool>) -> Self {
        let shared = Arc::new(TimerShared {
            clock,
            executor,
            state: Mutex::new(TimerState {
                entries: BTreeMap::new(),
                next_id: 0,
                accepting: true,
            }),
            wake: Condvar::new(),
        });
        let shared_clone = Arc::clone(&shared);
        let handle = thread::Builder::new()
            .name("agos-timer".to_owned())
            .spawn(move || timer_loop(&shared_clone))
            .expect("spawn timer thread");
        Self {
            shared,
            thread: Mutex::new(Some(handle)),
        }
    }

    /// Schedule a callback to be dispatched once `at_ms` is reached.
    pub fn schedule_at<F>(&self, at_ms: u64, callback: F) -> Result<TimerToken, TimerError>
    where
        F: FnOnce() + Send + 'static,
    {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !state.accepting {
            return Err(TimerError::Shutdown);
        }
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.entries.insert(
            id,
            TimerEntry {
                at_ms,
                callback: Box::new(callback),
            },
        );
        drop(state);
        self.shared.wake.notify_one();
        Ok(TimerToken { id })
    }

    /// Cancel a timer token.
    ///
    /// Returns `true` when the callback was still pending and is guaranteed not
    /// to run; returns `false` when the deadline already committed the
    /// callback or the token is unknown.
    pub fn cancel(&self, token: &TimerToken) -> bool {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let removed = state.entries.remove(&token.id).is_some();
        drop(state);
        if removed {
            self.shared.wake.notify_one();
        }
        removed
    }

    /// Wake the timer thread to re-evaluate the clock after a manual advance.
    ///
    /// The state lock is held across notify so a timer loop that read the old
    /// clock cannot miss the wake before entering wait_timeout.
    pub fn notify_time_changed(&self) {
        let _state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.shared.wake.notify_all();
    }

    /// Stop the timer thread, cancel pending timers, and join the thread.
    ///
    /// Idempotent.
    pub fn shutdown(&self) {
        {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.accepting = false;
            state.entries.clear();
        }
        self.shared.wake.notify_all();
        let handle = {
            let mut guard = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
            guard.take()
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for TimerService {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn timer_loop(shared: &Arc<TimerShared>) {
    loop {
        let mut due: Vec<TimerCallback> = Vec::new();
        {
            let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if !state.accepting {
                    return;
                }
                if state.entries.is_empty() {
                    state = shared
                        .wake
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                    continue;
                }
                let now_ms = shared.clock.now_ms();
                let earliest = state
                    .entries
                    .values()
                    .map(|entry| entry.at_ms)
                    .min()
                    .unwrap_or(u64::MAX);
                if earliest <= now_ms {
                    let mut due_ids: Vec<(u64, u64)> = state
                        .entries
                        .iter()
                        .filter(|(_, entry)| entry.at_ms <= now_ms)
                        .map(|(id, entry)| (entry.at_ms, *id))
                        .collect();
                    due_ids.sort_unstable();
                    for (_, id) in due_ids {
                        if let Some(entry) = state.entries.remove(&id) {
                            due.push(entry.callback);
                        }
                    }
                    break;
                }
                let wait_ms = (earliest - now_ms).min(MAX_WAIT_SLICE_MS);
                let (guard, _timeout) = shared
                    .wake
                    .wait_timeout(state, Duration::from_millis(wait_ms))
                    .unwrap_or_else(PoisonError::into_inner);
                state = guard;
            }
        }
        for callback in due {
            let executor = Arc::clone(&shared.executor);
            executor.spawn(callback);
        }
    }
}
