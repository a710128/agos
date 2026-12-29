//! Global single time-based event trigger thread.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/scheduler.md

use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use agos_domain::{ThreadId, TurnId};
use agos_scheduler::RequestId;
use agos_thread::ThreadTimerKey;

use crate::clock::Clock;

/// Clock/driving mode for the single timer thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerMode {
    /// Drive deadlines from the injected clock (system wall clock in production).
    Real,
    /// Fire deadlines only when [`crate::Kernel::advance_time_to`] is called.
    Manual,
}

/// Events delivered from the global time trigger thread to the kernel coordinator.
pub(crate) enum CoordinatorEvent {
    TimerFired {
        key: ThreadTimerKey,
        token: u64,
    },
    RetryDue {
        now_ms: u64,
    },
    DispatchModel {
        thread_id: ThreadId,
        request_id: RequestId,
        turn_id: TurnId,
    },
    Shutdown,
}

/// Commands accepted by the timer thread.
pub(crate) enum TimerCommand {
    SetRetryDeadline(Option<u64>),
    Add {
        key: ThreadTimerKey,
        token: u64,
        deadline_ms: u64,
    },
    Cancel {
        key: ThreadTimerKey,
    },
    Advance {
        now_ms: u64,
        reply: Sender<()>,
    },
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

    pub(crate) fn add(&self, key: ThreadTimerKey, token: u64, deadline_ms: u64) {
        let _ = self.tx.send(TimerCommand::Add {
            key,
            token,
            deadline_ms,
        });
    }

    pub(crate) fn cancel(&self, key: ThreadTimerKey) {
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
    timers: BTreeMap<ThreadTimerKey, (u64, u64)>,
    retry_deadline: Option<u64>,
    manual_now: Option<u64>,
}

impl TimerState {
    fn next_deadline(&self) -> Option<u64> {
        let timer_min = self.timers.values().map(|(deadline, _)| *deadline).min();
        match (timer_min, self.retry_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn fire_due(&mut self, now_ms: u64, coordinator_tx: &Sender<CoordinatorEvent>) {
        let due: Vec<(ThreadTimerKey, u64, u64)> = self
            .timers
            .iter()
            .filter(|(_, (deadline, _))| *deadline <= now_ms)
            .map(|(key, (deadline, token))| (key.clone(), *deadline, *token))
            .collect();
        for (key, _, token) in due {
            self.timers.remove(&key);
            let _ = coordinator_tx.send(CoordinatorEvent::TimerFired { key, token });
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
            TimerCommand::Add {
                key,
                token,
                deadline_ms,
            } => {
                self.timers.insert(key, (deadline_ms, token));
            }
            TimerCommand::Cancel { key } => {
                self.timers.remove(&key);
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
                timers: BTreeMap::new(),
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
