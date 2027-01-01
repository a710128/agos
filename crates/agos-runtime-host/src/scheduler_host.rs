//! Single-threaded scheduler driver loop hosted on a named OS thread.
//!
//! Spec: docs/architecture/scheduler.md

use crate::clock::HostClock;
use crate::timer::{TimerService, TimerToken};
use agos_domain::ThreadId;
use agos_scheduler::{CommandOutcome, Scheduler, SchedulerCommand, SchedulerError};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

/// Error returned by scheduler host handle calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostError {
    /// The scheduler loop thread is gone or shut down.
    Closed,
    /// The underlying scheduler rejected the command.
    Scheduler(SchedulerError),
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("scheduler host is closed"),
            Self::Scheduler(error) => write!(f, "scheduler error: {error}"),
        }
    }
}

impl std::error::Error for HostError {}

impl From<SchedulerError> for HostError {
    fn from(error: SchedulerError) -> Self {
        Self::Scheduler(error)
    }
}

enum HostMessage {
    Command {
        command: SchedulerCommand,
        reply: mpsc::SyncSender<Result<CommandOutcome, SchedulerError>>,
    },
    Metrics {
        reply: mpsc::SyncSender<agos_scheduler::SchedulerMetrics>,
    },
    RetryTimer {
        generation: u64,
    },
    Shutdown,
}

struct HostInner {
    tx: Sender<HostMessage>,
    join: Mutex<Option<JoinHandle<()>>>,
    closed: AtomicBool,
}

impl HostInner {
    fn close_and_join(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ = self.tx.send(HostMessage::Shutdown);
        let handle = {
            let mut guard = self.join.lock().unwrap_or_else(PoisonError::into_inner);
            guard.take()
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for HostInner {
    fn drop(&mut self) {
        self.close_and_join();
    }
}

/// Cloneable handle to a running scheduler host loop.
///
/// The loop owns the pure [`Scheduler`] on a single named thread
/// (`agos-scheduler`), calls it with the injected clock value, emits decisions
/// through the scheduler's injected sinks, and integrates retry-deadline timers
/// from the injected [`TimerService`].
#[derive(Clone)]
pub struct SchedulerHost {
    inner: Arc<HostInner>,
}

impl SchedulerHost {
    /// Start the single-threaded scheduler loop and return its handle.
    ///
    /// Shutdown order: callers should stop the host before shutting down the
    /// global timer service and before joining the execution pool.
    pub fn start(
        scheduler: Scheduler,
        clock: Arc<dyn HostClock>,
        timer: Arc<TimerService>,
    ) -> Self {
        let (tx, rx) = mpsc::channel();
        let loop_tx = tx.clone();
        let loop_clock = Arc::clone(&clock);
        let join = thread::Builder::new()
            .name("agos-scheduler".to_owned())
            .spawn(move || run_loop(scheduler, loop_clock, timer, rx, loop_tx))
            .expect("spawn scheduler host thread");
        Self {
            inner: Arc::new(HostInner {
                tx,
                join: Mutex::new(Some(join)),
                closed: AtomicBool::new(false),
            }),
        }
    }

    /// Submit one command and wait for its scheduler result.
    pub fn submit(&self, command: SchedulerCommand) -> Result<CommandOutcome, HostError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(HostError::Closed);
        }
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.inner
            .tx
            .send(HostMessage::Command {
                command,
                reply: reply_tx,
            })
            .map_err(|_| HostError::Closed)?;
        match reply_rx.recv() {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(error)) => Err(HostError::Scheduler(error)),
            Err(_) => Err(HostError::Closed),
        }
    }

    /// Convenience helper submitting a normal wake request for a thread.
    pub fn wake(&self, thread_id: ThreadId) -> Result<CommandOutcome, HostError> {
        self.submit(SchedulerCommand::RequestWake {
            thread_id,
            wake: true,
        })
    }

    /// Query the current in-memory scheduler metrics snapshot.
    pub fn metrics(&self) -> Result<agos_scheduler::SchedulerMetrics, HostError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(HostError::Closed);
        }
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.inner
            .tx
            .send(HostMessage::Metrics { reply: reply_tx })
            .map_err(|_| HostError::Closed)?;
        reply_rx.recv().map_err(|_| HostError::Closed)
    }

    /// Stop the loop after earlier queued commands, join its thread.
    ///
    /// Idempotent. Pending retry timers owned by the loop are cancelled.
    pub fn shutdown(&self) {
        self.inner.close_and_join();
    }

    /// Whether shutdown has been requested on this handle.
    pub fn is_shutdown(&self) -> bool {
        self.inner.closed.load(Ordering::SeqCst)
    }
}

fn run_loop(
    mut scheduler: Scheduler,
    clock: Arc<dyn HostClock>,
    timer: Arc<TimerService>,
    rx: Receiver<HostMessage>,
    tx: Sender<HostMessage>,
) {
    let mut timer_token: Option<TimerToken> = None;
    let mut timer_generation: u64 = 0;
    let mut scheduled_deadline: Option<u64> = None;

    while let Ok(message) = rx.recv() {
        match message {
            HostMessage::Command { command, reply } => {
                let result = scheduler.handle(clock.now_ms(), command);
                let _ = reply.send(result);
            }
            HostMessage::Metrics { reply } => {
                let _ = reply.send(scheduler.metrics());
            }
            HostMessage::RetryTimer { generation } => {
                if generation == timer_generation {
                    let _ = scheduler.handle(clock.now_ms(), SchedulerCommand::RetryDue);
                }
            }
            HostMessage::Shutdown => break,
        }

        let next_deadline = scheduler.next_retry_deadline_ms();
        if next_deadline != scheduled_deadline {
            if let Some(token) = timer_token.take() {
                timer.cancel(&token);
            }
            scheduled_deadline = next_deadline;
            timer_generation = timer_generation.wrapping_add(1);
            if let Some(at_ms) = next_deadline {
                let generation = timer_generation;
                let callback_tx = tx.clone();
                if let Ok(token) = timer.schedule_at(at_ms, move || {
                    let _ = callback_tx.send(HostMessage::RetryTimer { generation });
                }) {
                    timer_token = Some(token);
                }
            }
        }
    }
    if let Some(token) = timer_token.take() {
        timer.cancel(&token);
    }
}
