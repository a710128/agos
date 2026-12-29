//! Global single time-based event trigger thread.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/scheduler.md

use agos_domain::ToolCallId;
use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::clock::Clock;

/// Clock/driving mode for the single timer thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerMode {
    /// Drive deadlines from the injected clock (system wall clock in production).
    Real,
    /// Fire deadlines only when [`crate::Kernel::advance_time_to`] is called.
    Manual,
}

/// Deterministic timer slot key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TimerKey {
    Wait(ToolCallId),
    ShellTimeout(ToolCallId),
    Custom(String),
}

/// Events delivered from the global time trigger thread to the kernel coordinator.
pub(crate) enum CoordinatorEvent {
    WaitTimeout { call_id: ToolCallId },
    ShellTimeout { job_id: ToolCallId },
    CustomTimeout,
    RetryDue { now_ms: u64 },
    Shutdown,
}

/// Commands accepted by the timer thread.
pub(crate) enum TimerCommand {
    SetRetryDeadline(Option<u64>),
    Add { key: TimerKey, deadline_ms: u64 },
    Cancel { key: TimerKey },
    Advance { now_ms: u64, reply: Sender<()> },
    Shutdown,
}

/// Cloneable timer submission handle.
#[derive(Clone)]
pub(crate) struct TimerHandle {
    tx: Sender<TimerCommand>,
}

impl TimerHandle {
    pub(crate) fn new(tx: Sender<TimerCommand>) -> Self {
        Self { tx }
    }

    pub(crate) fn add(&self, key: TimerKey, deadline_ms: u64) {
        let _ = self.tx.send(TimerCommand::Add { key, deadline_ms });
    }

    pub(crate) fn cancel(&self, key: TimerKey) {
        let _ = self.tx.send(TimerCommand::Cancel { key });
    }

    pub(crate) fn advance(&self, now_ms: u64) -> Result<(), String> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(TimerCommand::Advance {
                now_ms,
                reply: reply_tx,
            })
            .map_err(|_| "timer thread is not running".to_owned())?;
        reply_rx
            .recv()
            .map_err(|_| "timer thread stopped before acknowledging advance".to_owned())
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.tx.send(TimerCommand::Shutdown);
    }
}

struct TimerState {
    manual: bool,
    waits: BTreeMap<TimerKey, u64>,
    retry_deadline: Option<u64>,
    manual_now: Option<u64>,
}

impl TimerState {
    fn next_deadline(&self) -> Option<u64> {
        let wait_min = self.waits.values().copied().min();
        match (wait_min, self.retry_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn fire_due(&mut self, now_ms: u64, coordinator_tx: &Sender<CoordinatorEvent>) {
        let due: Vec<(TimerKey, u64)> = self
            .waits
            .iter()
            .filter(|(_, deadline)| **deadline <= now_ms)
            .map(|(key, deadline)| (key.clone(), *deadline))
            .collect();
        for (key, _) in due {
            self.waits.remove(&key);
            match key {
                TimerKey::Wait(call_id) => {
                    let _ = coordinator_tx.send(CoordinatorEvent::WaitTimeout { call_id });
                }
                TimerKey::ShellTimeout(job_id) => {
                    let _ = coordinator_tx.send(CoordinatorEvent::ShellTimeout { job_id });
                }
                TimerKey::Custom(_) => {
                    let _ = coordinator_tx.send(CoordinatorEvent::CustomTimeout);
                }
            }
        }
        if let Some(deadline) = self.retry_deadline
            && deadline <= now_ms
        {
            self.retry_deadline = None;
            let _ = coordinator_tx.send(CoordinatorEvent::RetryDue { now_ms });
        }
    }

    fn handle_command(
        &mut self,
        command: TimerCommand,
        coordinator_tx: &Sender<CoordinatorEvent>,
    ) -> bool {
        match command {
            TimerCommand::Shutdown => return false,
            TimerCommand::SetRetryDeadline(deadline) => {
                self.retry_deadline = deadline;
            }
            TimerCommand::Add { key, deadline_ms } => {
                self.waits.insert(key, deadline_ms);
            }
            TimerCommand::Cancel { key } => {
                self.waits.remove(&key);
            }
            TimerCommand::Advance { now_ms, reply } => {
                if self.manual {
                    self.manual_now = Some(now_ms);
                    self.fire_due(now_ms, coordinator_tx);
                }
                let _ = reply.send(());
            }
        }
        if self.manual
            && let Some(now) = self.manual_now
        {
            self.fire_due(now, coordinator_tx);
        }
        true
    }
}

/// Spawn the global single timer thread.
pub(crate) fn spawn_timer_thread(
    mode: TimerMode,
    clock: std::sync::Arc<dyn Clock>,
    rx: Receiver<TimerCommand>,
    coordinator_tx: Sender<CoordinatorEvent>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("agos-time-event-trigger".to_owned())
        .spawn(move || {
            let mut state = TimerState {
                manual: matches!(mode, TimerMode::Manual),
                waits: BTreeMap::new(),
                retry_deadline: None,
                manual_now: None,
            };
            match mode {
                TimerMode::Manual => {
                    while let Ok(command) = rx.recv() {
                        if !state.handle_command(command, &coordinator_tx) {
                            break;
                        }
                    }
                }
                TimerMode::Real => loop {
                    let now_ms = clock.now().as_unix_millis();
                    state.fire_due(now_ms, &coordinator_tx);
                    let next = state.next_deadline();
                    match next {
                        None => match rx.recv() {
                            Ok(command) => {
                                if !state.handle_command(command, &coordinator_tx) {
                                    break;
                                }
                            }
                            Err(_) => break,
                        },
                        Some(deadline) => {
                            let current = clock.now().as_unix_millis();
                            if deadline <= current {
                                continue;
                            }
                            let wait = Duration::from_millis(deadline.saturating_sub(current));
                            match rx.recv_timeout(wait) {
                                Ok(command) => {
                                    if !state.handle_command(command, &coordinator_tx) {
                                        break;
                                    }
                                }
                                Err(mpsc::RecvTimeoutError::Timeout) => {}
                                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            }
                        }
                    }
                },
            }
        })
        .expect("spawning timer thread")
}
