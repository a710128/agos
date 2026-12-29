//! Host thread and command loop for the pure-policy `agos-scheduler` core.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/scheduler.md

use std::any::Any;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};

use agos_domain::ThreadId;
use agos_scheduler::types::{
    BackgroundOutcome, EnqueuedOutcome, InterruptOutcome, ModelCompletionOutcome,
    PriorityUpdateOutcome, RetryFailureOutcome, RetryWaitInfo, RunningRequestInfo,
    SlotReleaseOutcome, ThreadLifecycle, ThreadPhase, ThreadSnapshot, TickOutcome,
    ToolFinishOutcome,
};
use agos_scheduler::{
    ApplyLifecycleCommand, BackgroundForegroundToolCommand, BeginChildWaitCommand,
    ChildTurnFinishedCommand, DeleteBotCommand, DispatchCommand, DispatchRequest,
    EndChildWaitCommand, EnqueueTurnCommand, FinishToolCallCommand, InterruptCommand,
    LifecycleOutcome, MetricsSnapshotCommand, ModelFatalFailureCommand, ModelSuccessCommand,
    RegisterBotCommand, RegisterRootThreadCommand, RegisterSubthreadCommand,
    ReleaseModelSlotCommand, ReportJobCountsCommand, RetryableModelFailureCommand, Scheduler,
    SchedulerApi, SchedulerError, SchedulerMetrics, SetBasePriorityCommand, TickCommand,
    WaitChangeOutcome, WaitRegistration,
};

type BoxedCommand = Box<dyn FnOnce(&mut Scheduler) -> Box<dyn Any + Send> + Send>;

/// Dispatcher callback invoked on the scheduler host thread with dispatch directives.
pub(crate) type DispatchSink = Arc<RwLock<Option<Arc<dyn Fn(DispatchRequest) + Send + Sync>>>>;

pub(crate) enum SchedulerMessage {
    Run {
        now_ms: u64,
        command: BoxedCommand,
        auto_dispatch: bool,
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

/// Host adapter implementing `SchedulerApi` by serially driving one `Scheduler`.
pub(crate) struct SchedulerHost {
    tx: Sender<SchedulerMessage>,
    clock_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl SchedulerHost {
    fn now_ms(&self) -> u64 {
        (self.clock_ms)()
    }

    fn execute<F, R>(&self, now_ms: u64, auto_dispatch: bool, command: F) -> Result<R, String>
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
                auto_dispatch,
                reply: Some(reply_tx),
            })
            .map_err(|_| "scheduler host thread is not running".to_owned())?;
        let result = reply_rx
            .recv()
            .map_err(|_| "scheduler host thread stopped before replying".to_owned())?;
        result
            .downcast::<R>()
            .map(|value| *value)
            .map_err(|_| "scheduler reply type mismatch".to_owned())
    }

    fn execute_default<F, R>(&self, now_ms: u64, auto_dispatch: bool, command: F, default: R) -> R
    where
        F: FnOnce(&mut Scheduler) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.execute(now_ms, auto_dispatch, command)
            .unwrap_or(default)
    }

    fn map_host_error(error: String) -> SchedulerError {
        SchedulerError::InvalidConfig(error)
    }

    pub(crate) fn pause_dispatch(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(SchedulerMessage::PauseDispatch { reply: reply_tx })
            .map_err(|_| "scheduler host thread is not running".to_owned())?;
        reply_rx
            .recv()
            .map_err(|_| "scheduler host thread stopped before acknowledging pause".to_owned())
    }

    pub(crate) fn resume_dispatch(&self, now_ms: u64) -> Result<(), String> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(SchedulerMessage::ResumeDispatch {
                now_ms,
                reply: reply_tx,
            })
            .map_err(|_| "scheduler host thread is not running".to_owned())?;
        reply_rx
            .recv()
            .map_err(|_| "scheduler host thread stopped before acknowledging resume".to_owned())
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.tx.send(SchedulerMessage::Shutdown);
    }
}

fn map_error(error: String) -> SchedulerError {
    SchedulerHost::map_host_error(error)
}

impl SchedulerApi for SchedulerHost {
    fn register_bot(&self, command: RegisterBotCommand) -> Result<(), SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.register_bot(command.bot_id, command.priority)
        })
        .map_err(map_error)?
    }

    fn register_root_thread(
        &self,
        command: RegisterRootThreadCommand,
    ) -> Result<u8, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.register_root_thread(command.thread_id, &command.bot_id)
        })
        .map_err(map_error)?
    }

    fn register_subthread(&self, command: RegisterSubthreadCommand) -> Result<u8, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.register_subthread(
                command.thread_id,
                &command.parent_thread_id,
                command.priority,
            )
        })
        .map_err(map_error)?
    }

    fn set_base_priority(
        &self,
        command: SetBasePriorityCommand,
    ) -> Result<PriorityUpdateOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.set_base_priority(&command.thread_id, command.priority)
        })
        .map_err(map_error)?
    }

    fn enqueue_turn(&self, command: EnqueueTurnCommand) -> Result<EnqueuedOutcome, SchedulerError> {
        let now = command.now_ms;
        self.execute(now, true, move |scheduler| {
            scheduler.enqueue_turn(&command.thread_id, command.turn, command.now_ms)
        })
        .map_err(map_error)?
    }

    fn dispatch_ready(&self, command: DispatchCommand) -> Vec<DispatchRequest> {
        self.execute_default(
            command.now_ms,
            false,
            move |scheduler| scheduler.dispatch_ready(command.now_ms),
            Vec::new(),
        )
    }

    fn complete_model_success(&self, command: ModelSuccessCommand) -> ModelCompletionOutcome {
        self.execute_default(
            command.now_ms,
            true,
            move |scheduler| {
                scheduler.complete_model_success(
                    command.request_id,
                    command.completion,
                    command.now_ms,
                )
            },
            ModelCompletionOutcome::default(),
        )
    }

    fn complete_model_fatal_failure(
        &self,
        command: ModelFatalFailureCommand,
    ) -> ModelCompletionOutcome {
        self.execute_default(
            self.now_ms(),
            true,
            move |scheduler| scheduler.complete_model_fatal_failure(command.request_id),
            ModelCompletionOutcome::default(),
        )
    }

    fn report_model_retryable_failure(
        &self,
        command: RetryableModelFailureCommand,
    ) -> RetryFailureOutcome {
        let now = command.now_ms;
        self.execute_default(
            now,
            true,
            move |scheduler| {
                scheduler.report_model_retryable_failure(
                    command.request_id,
                    command.report,
                    command.now_ms,
                )
            },
            RetryFailureOutcome::Ignored {
                released_slot: false,
            },
        )
    }

    fn release_model_slot(&self, command: ReleaseModelSlotCommand) -> SlotReleaseOutcome {
        self.execute_default(
            self.now_ms(),
            true,
            move |scheduler| scheduler.release_model_slot(command.request_id),
            SlotReleaseOutcome::default(),
        )
    }

    fn tick(&self, command: TickCommand) -> TickOutcome {
        self.execute_default(
            command.now_ms,
            true,
            move |scheduler| scheduler.tick(command.now_ms),
            TickOutcome::default(),
        )
    }

    fn begin_child_wait(
        &self,
        command: BeginChildWaitCommand,
    ) -> Result<WaitRegistration, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.begin_child_wait(&command.parent_id, &command.child_id, &command.call_id)
        })
        .map_err(map_error)?
    }

    fn end_child_wait(
        &self,
        command: EndChildWaitCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.end_child_wait(&command.parent_id, &command.child_id, &command.call_id)
        })
        .map_err(map_error)?
    }

    fn timeout_child_wait(
        &self,
        command: EndChildWaitCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.timeout_child_wait(&command.parent_id, &command.child_id, &command.call_id)
        })
        .map_err(map_error)?
    }

    fn background_foreground_tool(
        &self,
        command: BackgroundForegroundToolCommand,
    ) -> Result<BackgroundOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.background_foreground_tool(&command.parent_id, &command.call_id)
        })
        .map_err(map_error)?
    }

    fn notify_child_turn_finished(
        &self,
        command: ChildTurnFinishedCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.notify_child_turn_finished(&command.child_id)
        })
        .map_err(map_error)?
    }

    fn finish_tool_call(
        &self,
        command: FinishToolCallCommand,
    ) -> Result<ToolFinishOutcome, SchedulerError> {
        let now = command.now_ms;
        self.execute(now, true, move |scheduler| {
            scheduler.finish_tool_call(&command.thread_id, &command.call_id, command.now_ms)
        })
        .map_err(map_error)?
    }

    fn interrupt(&self, command: InterruptCommand) -> Result<InterruptOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.interrupt(&command.thread_id)
        })
        .map_err(map_error)?
    }

    fn apply_lifecycle(
        &self,
        command: ApplyLifecycleCommand,
    ) -> Result<LifecycleOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.apply_lifecycle(&command.thread_id, command.operation)
        })
        .map_err(map_error)?
    }

    fn delete_bot(&self, command: DeleteBotCommand) -> Result<LifecycleOutcome, SchedulerError> {
        self.execute(self.now_ms(), true, move |scheduler| {
            scheduler.delete_bot(&command.bot_id)
        })
        .map_err(map_error)?
    }

    fn report_job_counts(&self, command: ReportJobCountsCommand) {
        let _ = self.execute(self.now_ms(), false, move |scheduler| {
            scheduler.report_job_counts(command.running, command.backgrounded);
        });
    }

    fn metrics_snapshot(&self, command: MetricsSnapshotCommand) -> SchedulerMetrics {
        self.execute_default(
            command.now_ms,
            false,
            move |scheduler| scheduler.metrics_snapshot(command.now_ms),
            SchedulerMetrics::default(),
        )
    }

    fn max_queued_turns(&self) -> usize {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.config().max_queued_turns,
            0,
        )
    }

    fn record_admission_rejected(&self) {
        let _ = self.execute(self.now_ms(), false, move |scheduler| {
            scheduler.record_admission_rejected();
        });
    }

    fn thread_snapshot(&self, thread_id: &ThreadId) -> Option<ThreadSnapshot> {
        let thread_id = thread_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.thread_snapshot(&thread_id),
            None,
        )
    }

    fn phase(&self, thread_id: &ThreadId) -> Option<ThreadPhase> {
        let thread_id = thread_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.phase(&thread_id),
            None,
        )
    }

    fn lifecycle(&self, thread_id: &ThreadId) -> Option<ThreadLifecycle> {
        let thread_id = thread_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.lifecycle(&thread_id),
            None,
        )
    }

    fn base_priority(&self, thread_id: &ThreadId) -> Option<u8> {
        let thread_id = thread_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.base_priority(&thread_id),
            None,
        )
    }

    fn effective_priority(&self, thread_id: &ThreadId) -> Option<u8> {
        let thread_id = thread_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.effective_priority(&thread_id),
            None,
        )
    }

    fn waiting_on(&self, parent_id: &ThreadId) -> Option<Vec<ThreadId>> {
        let parent_id = parent_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.waiting_on(&parent_id),
            None,
        )
    }

    fn waiters(&self, child_id: &ThreadId) -> Option<ThreadId> {
        let child_id = child_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.waiters(&child_id),
            None,
        )
    }

    fn wait_call_ids(&self, parent_id: &ThreadId, child_id: &ThreadId) -> Option<Vec<String>> {
        let parent_id = parent_id.clone();
        let child_id = child_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.wait_call_ids(&parent_id, &child_id),
            None,
        )
    }

    fn wait_edge_count(&self) -> usize {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.wait_edge_count(),
            0,
        )
    }

    fn ready_order(&self) -> Vec<ThreadId> {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.ready_order(),
            Vec::new(),
        )
    }

    fn queued_for_slot_order(&self) -> Vec<ThreadId> {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.queued_for_slot_order(),
            Vec::new(),
        )
    }

    fn retry_wait_order(&self) -> Vec<ThreadId> {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.retry_wait_order(),
            Vec::new(),
        )
    }

    fn retry_wait_info(&self, thread_id: &ThreadId) -> Option<RetryWaitInfo> {
        let thread_id = thread_id.clone();
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.retry_wait_info(&thread_id),
            None,
        )
    }

    fn next_retry_deadline_ms(&self) -> Option<u64> {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.next_retry_deadline_ms(),
            None,
        )
    }

    fn running_request(&self, request_id: agos_scheduler::RequestId) -> Option<RunningRequestInfo> {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.running_request(request_id),
            None,
        )
    }

    fn in_flight_count(&self) -> usize {
        self.execute_default(
            self.now_ms(),
            false,
            move |scheduler| scheduler.in_flight_count(),
            0,
        )
    }
}

/// Create the scheduler host channel pair and sink.
pub(crate) fn scheduler_channel(
    clock_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> (SchedulerHost, Receiver<SchedulerMessage>, DispatchSink) {
    let (tx, rx) = mpsc::channel();
    let sink: DispatchSink = Arc::new(RwLock::new(None));
    (SchedulerHost { tx, clock_ms }, rx, sink)
}

pub(crate) fn set_dispatch_sink(
    sink: &DispatchSink,
    dispatcher: Arc<dyn Fn(DispatchRequest) + Send + Sync>,
) {
    *sink.write().unwrap_or_else(|p| p.into_inner()) = Some(dispatcher);
}

pub(crate) fn spawn_scheduler_thread(
    mut scheduler: Scheduler,
    rx: Receiver<SchedulerMessage>,
    sink: DispatchSink,
    timer_tx: Sender<crate::timer::TimerCommand>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("agos-scheduler-core".to_owned())
        .spawn(move || {
            let mut paused = false;
            let dispatch = |scheduler: &mut Scheduler, now_ms: u64| {
                let dispatches = scheduler.dispatch_ready(now_ms);
                let dispatcher = sink.read().unwrap_or_else(|p| p.into_inner()).clone();
                if let Some(dispatcher) = dispatcher {
                    for dispatch in dispatches {
                        dispatcher(dispatch);
                    }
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
                        auto_dispatch,
                        reply,
                    } => {
                        let result = command(&mut scheduler);
                        if auto_dispatch && !paused {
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
