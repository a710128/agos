//! Host thread and command queue for the pure-policy `agos-scheduler` core.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/scheduler.md

use std::any::Any;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};

use agos_scheduler::Scheduler;

/// Submission handle for the single-threaded scheduler command loop.
#[derive(Clone)]
pub(crate) struct SchedulerHandle {
    tx: Sender<SchedulerMessage>,
}

type BoxedCommand = Box<dyn FnOnce(&mut Scheduler) -> Box<dyn Any + Send> + Send>;

pub(crate) enum SchedulerMessage {
    Run {
        now_ms: u64,
        command: BoxedCommand,
        reply: Option<Sender<Box<dyn Any + Send>>>,
    },
    PauseDispatch {
        reply: Sender<()>,
    },
    ResumeDispatch {
        now_ms: u64,
        reply: Sender<()>,
    },
    Shutdown,
}

impl SchedulerHandle {
    pub(crate) fn new(tx: Sender<SchedulerMessage>) -> Self {
        Self { tx }
    }

    /// Run a pure in-memory scheduler command and wait for its typed result.
    pub(crate) fn execute<F, R>(&self, now_ms: u64, command: F) -> Result<R, String>
    where
        F: FnOnce(&mut Scheduler) -> R + Send + 'static,
        R: Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(SchedulerMessage::Run {
                now_ms,
                command: Box::new(move |scheduler| {
                    Box::new(command(scheduler)) as Box<dyn Any + Send>
                }),
                reply: Some(reply_tx),
            })
            .map_err(|_| "scheduler thread is not running".to_owned())?;
        let result = reply_rx
            .recv()
            .map_err(|_| "scheduler thread stopped before replying".to_owned())?;
        result
            .downcast::<R>()
            .map(|value| *value)
            .map_err(|_| "scheduler reply type mismatch".to_owned())
    }

    /// Submit a pure scheduler command without waiting for a reply.
    pub(crate) fn execute_detached<F>(&self, now_ms: u64, command: F)
    where
        F: FnOnce(&mut Scheduler) + Send + 'static,
    {
        let _ = self.tx.send(SchedulerMessage::Run {
            now_ms,
            command: Box::new(move |scheduler| {
                command(scheduler);
                Box::new(()) as Box<dyn Any + Send>
            }),
            reply: None,
        });
    }

    /// Pause dispatch directives until [`Self::resume_dispatch`] is called.
    pub(crate) fn pause_dispatch(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(SchedulerMessage::PauseDispatch { reply: reply_tx })
            .map_err(|_| "scheduler thread is not running".to_owned())?;
        reply_rx
            .recv()
            .map_err(|_| "scheduler thread stopped before acknowledging pause".to_owned())
    }

    /// Resume dispatch and emit ready directives for all queued work.
    pub(crate) fn resume_dispatch(&self, now_ms: u64) -> Result<(), String> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(SchedulerMessage::ResumeDispatch {
                now_ms,
                reply: reply_tx,
            })
            .map_err(|_| "scheduler thread is not running".to_owned())?;
        reply_rx
            .recv()
            .map_err(|_| "scheduler thread stopped before acknowledging resume".to_owned())
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.tx.send(SchedulerMessage::Shutdown);
    }
}

/// Event sink receiving dispatch directives and timer-triggered work.
pub(crate) enum CoordinatorEvent {
    Dispatch(agos_scheduler::DispatchRequest),
    WaitTimeout { call_id: agos_domain::ToolCallId },
    ShellTimeout { job_id: agos_domain::ToolCallId },
    RetryDue { now_ms: u64 },
    Shutdown,
}

/// Spawn the scheduler host thread that serially drives the pure-policy core.
pub(crate) fn spawn_scheduler_thread(
    mut scheduler: Scheduler,
    rx: Receiver<SchedulerMessage>,
    coordinator_tx: Sender<CoordinatorEvent>,
    timer_tx: Sender<crate::timer::TimerCommand>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("agos-scheduler-core".to_owned())
        .spawn(move || {
            let mut paused = false;
            let dispatch = |scheduler: &mut Scheduler, now_ms: u64| {
                let dispatches = scheduler.dispatch_ready(now_ms);
                for dispatch in dispatches {
                    let _ = coordinator_tx.send(CoordinatorEvent::Dispatch(dispatch));
                }
                let _ = timer_tx.send(crate::timer::TimerCommand::SetRetryDeadline(
                    scheduler.next_retry_deadline_ms(),
                ));
            };
            while let Ok(message) = rx.recv() {
                match message {
                    SchedulerMessage::Shutdown => break,
                    SchedulerMessage::PauseDispatch { reply } => {
                        paused = true;
                        let _ = reply.send(());
                    }
                    SchedulerMessage::ResumeDispatch { now_ms, reply } => {
                        paused = false;
                        dispatch(&mut scheduler, now_ms);
                        let _ = reply.send(());
                    }
                    SchedulerMessage::Run {
                        now_ms,
                        command,
                        reply,
                    } => {
                        let result = command(&mut scheduler);
                        if !paused {
                            dispatch(&mut scheduler, now_ms);
                        }
                        if let Some(reply) = reply {
                            let _ = reply.send(result);
                        }
                    }
                }
            }
        })
        .expect("spawning scheduler thread")
}
