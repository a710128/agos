//! Runtime host primitive tests: pool, timer service, scheduler host loop.

use agos_domain::{DeterministicIdGenerator, IdGenerator, ThreadId};
use agos_runtime_host::{
    ExecutionPool, HostClock, HostError, ManualClock, SchedulerHost, SpawnError, SystemClock,
    TimerError, TimerService,
};
use agos_scheduler::{
    CommandOutcome, DispatchDecision, DispatchSink, Scheduler, SchedulerCommand, SchedulerConfig,
    SchedulerError, SchedulerSinks, WakeSink,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

const RECV_TIMEOUT: Duration = Duration::from_secs(3);

#[test]
fn execution_pool_runs_tasks_concurrently_bounded_by_workers() {
    let pool = Arc::new(ExecutionPool::new(2));
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();

    for index in 0..4 {
        let pool_handle = Arc::clone(&pool);
        let active = Arc::clone(&active);
        let max_active = Arc::clone(&max_active);
        let gate = Arc::clone(&gate);
        let started_tx = started_tx.clone();
        let done_tx = done_tx.clone();
        pool_handle
            .try_spawn(move || {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(now, Ordering::SeqCst);
                started_tx.send(index).expect("started send");
                let (lock, condvar) = &*gate;
                let mut open = lock.lock().expect("gate lock");
                while !*open {
                    open = condvar.wait(open).expect("gate wait");
                }
                drop(open);
                active.fetch_sub(1, Ordering::SeqCst);
                done_tx.send(index).expect("done send");
            })
            .expect("spawn task");
    }
    drop(started_tx);
    drop(done_tx);

    let first = started_rx.recv_timeout(RECV_TIMEOUT).expect("first start");
    let second = started_rx.recv_timeout(RECV_TIMEOUT).expect("second start");
    assert_ne!(first, second);
    // Only two workers exist, so a third task cannot start while both block.
    assert_eq!(max_active.load(Ordering::SeqCst), 2);
    assert!(matches!(
        started_rx.recv_timeout(Duration::from_millis(20)),
        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected)
    ));

    {
        let (lock, condvar) = &*gate;
        let mut open = lock.lock().expect("gate lock");
        *open = true;
        condvar.notify_all();
    }
    let mut completed = 0;
    while completed < 4 {
        done_rx
            .recv_timeout(RECV_TIMEOUT)
            .expect("all tasks complete");
        completed += 1;
    }
    assert_eq!(max_active.load(Ordering::SeqCst), 2);
    drop(pool);
}

#[test]
fn execution_pool_isolates_panics_and_counts_them() {
    let pool = Arc::new(ExecutionPool::new(1));
    let (signal_tx, signal_rx) = mpsc::channel();
    let signal_tx_clone = signal_tx.clone();
    pool.try_spawn(move || {
        panic!("intentional pool panic");
    })
    .expect("panic task accepted");
    pool.try_spawn(move || {
        signal_tx_clone.send("alive").expect("alive send");
    })
    .expect("follow-up task accepted");
    assert_eq!(
        signal_rx
            .recv_timeout(RECV_TIMEOUT)
            .expect("worker survives"),
        "alive"
    );
    assert_eq!(pool.panic_count(), 1);

    // A second panic also increments the counter and workers keep serving.
    pool.try_spawn(|| panic!("second panic"))
        .expect("second panic task");
    pool.try_spawn(move || {
        signal_tx.send("still-alive").expect("send");
    })
    .expect("task after second panic");
    assert_eq!(
        signal_rx.recv_timeout(RECV_TIMEOUT).expect("still alive"),
        "still-alive"
    );
    assert_eq!(pool.panic_count(), 2);
    drop(pool);
}

#[test]
fn execution_pool_graceful_shutdown_drains_queued_and_rejects_new_tasks() {
    let pool = Arc::new(ExecutionPool::new(1));
    let counter = Arc::new(AtomicUsize::new(0));
    let total = 16;
    for _ in 0..total {
        let counter = Arc::clone(&counter);
        pool.spawn(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
    }
    let pool_after = Arc::clone(&pool);
    pool.shutdown();
    // Graceful shutdown drained all accepted tasks before joining.
    assert_eq!(counter.load(Ordering::SeqCst), total);
    // New tasks are rejected by try_spawn and dropped by fire-and-forget spawn.
    assert_eq!(
        pool_after.try_spawn(|| panic!("must not run after shutdown")),
        Err(SpawnError::Closed)
    );
    let dropped_marker = Arc::new(AtomicUsize::new(0));
    let marker = Arc::clone(&dropped_marker);
    pool.spawn(move || {
        marker.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(dropped_marker.load(Ordering::SeqCst), 0);
    // Idempotent shutdown.
    pool.shutdown();
}

#[test]
fn execution_pool_bounded_queue_reports_full() {
    let pool = Arc::new(ExecutionPool::with_queue_capacity(1, 1));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let (started_tx, started_rx) = mpsc::channel();
    let worker_gate = Arc::clone(&gate);
    pool.try_spawn(move || {
        started_tx.send(()).expect("started");
        let (lock, condvar) = &*worker_gate;
        let mut open = lock.lock().expect("lock");
        while !*open {
            open = condvar.wait(open).expect("wait");
        }
    })
    .expect("blocking task accepted");
    started_rx.recv_timeout(RECV_TIMEOUT).expect("worker busy");
    let (signal_tx, signal_rx) = mpsc::channel();
    pool.try_spawn(move || {
        signal_tx.send("queued").expect("queued send");
    })
    .expect("queue has one slot");
    assert_eq!(
        pool.try_spawn(|| panic!("queue full task must not run")),
        Err(SpawnError::QueueFull)
    );
    {
        let (lock, condvar) = &*gate;
        let mut open = lock.lock().expect("lock");
        *open = true;
        condvar.notify_all();
    }
    assert_eq!(
        signal_rx
            .recv_timeout(RECV_TIMEOUT)
            .expect("queued task runs"),
        "queued"
    );
    pool.shutdown();
}

#[test]
fn execution_pool_drop_is_graceful() {
    let counter = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = mpsc::channel();
    {
        let pool = ExecutionPool::new(2);
        for _ in 0..8 {
            let counter = Arc::clone(&counter);
            let done_tx = done_tx.clone();
            pool.spawn(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                done_tx.send(()).expect("done");
            });
        }
    }
    // Drop joined workers; all queued tasks finished before returning.
    assert_eq!(counter.load(Ordering::SeqCst), 8);
    for _ in 0..8 {
        done_rx.recv_timeout(RECV_TIMEOUT).expect("completion");
    }
}

#[test]
fn manual_clock_advances_deterministically() {
    let clock = ManualClock::new(100);
    assert_eq!(clock.now_ms(), 100);
    assert_eq!(clock.advance_ms(25), 125);
    assert_eq!(clock.now_ms(), 125);
    assert_eq!(clock.set_ms(10), 10);
    assert_eq!(clock.now_ms(), 10);
}

#[test]
fn timer_fires_at_deadline_under_manual_clock() {
    let clock = Arc::new(ManualClock::new(0));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let (tx, rx) = mpsc::channel();
    let token = timer
        .schedule_at(100, move || {
            tx.send("fired").expect("fire send");
        })
        .expect("schedule");
    timer.notify_time_changed();
    assert!(matches!(
        rx.recv_timeout(Duration::from_millis(30)),
        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected)
    ));
    clock.set_ms(99);
    timer.notify_time_changed();
    assert!(matches!(
        rx.recv_timeout(Duration::from_millis(30)),
        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected)
    ));
    clock.set_ms(100);
    timer.notify_time_changed();
    assert_eq!(rx.recv_timeout(RECV_TIMEOUT).expect("fired"), "fired");
    assert!(!timer.cancel(&token));
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn inv_mod_4_timer_cancel_before_deadline_discards_callback() {
    // INV-MOD-4: a cancelled deadline discards its late callback and never
    // writes effects after cancellation, mirroring late model result discard.
    let clock = Arc::new(ManualClock::new(0));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let (cancelled_tx, cancelled_rx) = mpsc::channel();
    let token = timer
        .schedule_at(100, move || {
            cancelled_tx.send("cancelled").expect("send");
        })
        .expect("schedule cancelled");
    assert!(timer.cancel(&token));

    let (sentinel_tx, sentinel_rx) = mpsc::channel();
    timer
        .schedule_at(100, move || {
            sentinel_tx.send("sentinel").expect("send");
        })
        .expect("schedule sentinel");
    clock.set_ms(100);
    timer.notify_time_changed();
    assert_eq!(
        sentinel_rx.recv_timeout(RECV_TIMEOUT).expect("sentinel"),
        "sentinel"
    );
    assert!(cancelled_rx.try_recv().is_err());
    // Re-cancelling an already cancelled token returns false.
    assert!(!timer.cancel(&token));
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn timer_schedules_multiple_deadlines_in_order() {
    let clock = Arc::new(ManualClock::new(0));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let (tx, rx) = mpsc::channel();
    let first_tx = tx.clone();
    let second_tx = tx.clone();
    timer
        .schedule_at(200, move || first_tx.send("late").expect("send"))
        .expect("schedule late");
    timer
        .schedule_at(50, move || second_tx.send("early").expect("send"))
        .expect("schedule early");
    clock.set_ms(50);
    timer.notify_time_changed();
    assert_eq!(rx.recv_timeout(RECV_TIMEOUT).expect("early"), "early");
    clock.set_ms(199);
    timer.notify_time_changed();
    assert!(rx.try_recv().is_err());
    clock.set_ms(200);
    timer.notify_time_changed();
    assert_eq!(rx.recv_timeout(RECV_TIMEOUT).expect("late"), "late");
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn timer_blocking_callback_does_not_block_timer_thread() {
    let clock = Arc::new(ManualClock::new(0));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let (blocked_started_tx, blocked_started_rx) = mpsc::channel();
    let blocked_gate = Arc::clone(&gate);
    timer
        .schedule_at(10, move || {
            blocked_started_tx.send(()).expect("started");
            let (lock, condvar) = &*blocked_gate;
            let mut open = lock.lock().expect("lock");
            while !*open {
                open = condvar.wait(open).expect("wait");
            }
        })
        .expect("schedule blocking");
    let (fast_tx, fast_rx) = mpsc::channel();
    timer
        .schedule_at(20, move || fast_tx.send("fast").expect("send"))
        .expect("schedule fast");

    clock.set_ms(10);
    timer.notify_time_changed();
    blocked_started_rx
        .recv_timeout(RECV_TIMEOUT)
        .expect("blocking callback on pool worker");
    clock.set_ms(20);
    timer.notify_time_changed();
    // The second callback must run even though the first occupies one worker.
    assert_eq!(
        fast_rx.recv_timeout(RECV_TIMEOUT).expect("fast callback"),
        "fast"
    );
    {
        let (lock, condvar) = &*gate;
        let mut open = lock.lock().expect("lock");
        *open = true;
        condvar.notify_all();
    }
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn timer_shutdown_cancels_pending_and_rejects_new_schedules() {
    let clock = Arc::new(ManualClock::new(0));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let (tx, rx) = mpsc::channel();
    let _token = timer
        .schedule_at(100, move || {
            tx.send("never").expect("send");
        })
        .expect("schedule");
    timer.shutdown();
    assert_eq!(timer.schedule_at(1, || {}), Err(TimerError::Shutdown));
    clock.set_ms(1000);
    timer.notify_time_changed();
    assert!(rx.try_recv().is_err());
    // Idempotent shutdown and drop.
    timer.shutdown();
    drop(timer);
    pool.shutdown();
}

#[test]
fn timer_cancel_race_with_fire_is_safe() {
    let clock = Arc::new(ManualClock::new(0));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let (fired_tx, fired_rx) = mpsc::channel();
    let count = 24;
    let mut tokens = Vec::new();
    for _ in 0..count {
        let tx = fired_tx.clone();
        tokens.push(
            timer
                .schedule_at(10, move || {
                    tx.send(()).expect("send");
                })
                .expect("schedule"),
        );
    }
    clock.set_ms(10);
    timer.notify_time_changed();
    let mut cancelled_ok = 0;
    let mut cancelled_false = 0;
    for token in &tokens {
        if timer.cancel(token) {
            cancelled_ok += 1;
        } else {
            cancelled_false += 1;
        }
    }
    // Every token whose cancel returned false must eventually fire; tokens
    // whose cancel returned true must never fire.
    let mut fired = 0;
    while fired < cancelled_false {
        fired_rx
            .recv_timeout(RECV_TIMEOUT)
            .expect("committed callback fires");
        fired += 1;
    }
    assert!(
        matches!(
            fired_rx.recv_timeout(Duration::from_millis(30)),
            Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected)
        ),
        "cancelled callbacks must not fire"
    );
    assert_eq!(cancelled_ok + cancelled_false, count);
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn timer_with_real_clock_fires_for_short_delay() {
    let clock = Arc::new(SystemClock);
    let pool = Arc::new(ExecutionPool::new(1));
    let timer = TimerService::new(clock.clone(), pool.clone());
    let (tx, rx) = mpsc::channel();
    let deadline = clock.now_ms() + 30;
    timer
        .schedule_at(deadline, move || {
            tx.send("real").expect("send");
        })
        .expect("schedule");
    assert_eq!(rx.recv_timeout(RECV_TIMEOUT).expect("fired"), "real");
    timer.shutdown();
    pool.shutdown();
}

#[derive(Default)]
struct RecordingDispatch {
    decisions: Mutex<Vec<DispatchDecision>>,
}

impl DispatchSink for RecordingDispatch {
    fn dispatch(&self, decision: DispatchDecision) {
        self.decisions.lock().expect("lock").push(decision);
    }
}

struct ChannelWake {
    tx: Mutex<mpsc::Sender<ThreadId>>,
}

impl WakeSink for ChannelWake {
    fn wake(&self, thread_id: ThreadId) {
        self.tx.lock().expect("lock").send(thread_id).expect("send");
    }
}

type HostFixture = (
    SchedulerHost,
    Arc<ManualClock>,
    Arc<TimerService>,
    Arc<ExecutionPool>,
    Arc<RecordingDispatch>,
    Receiver<ThreadId>,
    DeterministicIdGenerator,
);

fn host_fixture(config: SchedulerConfig) -> HostFixture {
    let clock = Arc::new(ManualClock::new(1_000));
    let pool = Arc::new(ExecutionPool::new(2));
    let timer = Arc::new(TimerService::new(clock.clone(), pool.clone()));
    let dispatch = Arc::new(RecordingDispatch::default());
    let (wake_tx, wake_rx) = mpsc::channel();
    let wake = Arc::new(ChannelWake {
        tx: Mutex::new(wake_tx),
    });
    let scheduler = Scheduler::new(config, SchedulerSinks::new(dispatch.clone(), wake));
    let host = SchedulerHost::start(scheduler, clock.clone(), timer.clone());
    (
        host,
        clock,
        timer,
        pool,
        dispatch,
        wake_rx,
        DeterministicIdGenerator::new(1_700_000_000_000),
    )
}

#[test]
fn scheduler_host_drives_commands_and_emits_sink_decisions() {
    let (host, clock, timer, pool, dispatch, _wake_rx, ids) =
        host_fixture(SchedulerConfig::new(1, Vec::new()));
    let thread_id = ids.next_thread_id();
    host.submit(SchedulerCommand::RegisterThread {
        thread_id: thread_id.clone(),
        parent: None,
        base_priority: 128,
        internal: false,
        ephemeral: false,
    })
    .expect("register");
    assert_eq!(
        host.wake(thread_id.clone()).expect("wake"),
        CommandOutcome::Wake(agos_scheduler::WakeOutcome::Admitted)
    );
    host.submit(SchedulerCommand::RequestSlot {
        thread_id: thread_id.clone(),
        driver: "mock".to_owned(),
        model: "mock".to_owned(),
    })
    .expect("request slot");
    assert_eq!(
        dispatch.decisions.lock().expect("lock").clone(),
        vec![DispatchDecision::StartModel {
            thread_id: thread_id.clone()
        }]
    );
    // Injected clock is visible through the retry timer integration.
    assert_eq!(clock.now_ms(), 1_000);
    host.shutdown();
    assert!(host.is_shutdown());
    assert_eq!(
        host.submit(SchedulerCommand::RetryDue),
        Err(HostError::Closed)
    );
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn scheduler_host_surfaces_scheduler_errors() {
    let mut config = SchedulerConfig::new(1, Vec::new());
    config.max_queued_turns = 0;
    let (host, _clock, timer, pool, _dispatch, _wake_rx, ids) = host_fixture(config);
    let thread_id = ids.next_thread_id();
    host.submit(SchedulerCommand::RegisterThread {
        thread_id: thread_id.clone(),
        parent: None,
        base_priority: 128,
        internal: false,
        ephemeral: false,
    })
    .expect("register");
    assert_eq!(
        host.wake(thread_id),
        Err(HostError::Scheduler(SchedulerError::QuotaExceeded))
    );
    host.shutdown();
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn scheduler_host_integrates_global_timer_for_retry_due_without_polling() {
    let (host, clock, timer, pool, dispatch, wake_rx, ids) =
        host_fixture(SchedulerConfig::new(1, Vec::new()));
    let thread_id = ids.next_thread_id();
    host.submit(SchedulerCommand::RegisterThread {
        thread_id: thread_id.clone(),
        parent: None,
        base_priority: 128,
        internal: false,
        ephemeral: false,
    })
    .expect("register");
    host.submit(SchedulerCommand::ScheduleRetry {
        thread_id: thread_id.clone(),
        next_attempt_at_ms: 1_100,
        error: "transient".to_owned(),
    })
    .expect("schedule retry");
    // Nothing fires before the deadline.
    clock.set_ms(1_099);
    timer.notify_time_changed();
    assert!(matches!(
        wake_rx.recv_timeout(Duration::from_millis(30)),
        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected)
    ));
    // At the deadline the timer thread wakes the host loop and RetryDue emits
    // a wake through the injected sink.
    clock.set_ms(1_100);
    timer.notify_time_changed();
    assert_eq!(
        wake_rx.recv_timeout(RECV_TIMEOUT).expect("retry wake"),
        thread_id
    );
    let phase = host
        .submit(SchedulerCommand::RequestWake {
            thread_id: thread_id.clone(),
            wake: false,
        })
        .expect("wake false");
    assert_eq!(
        phase,
        CommandOutcome::Wake(agos_scheduler::WakeOutcome::NotQueued)
    );
    // Requesting a slot now dispatches because RetryDue promoted the thread.
    host.wake(thread_id.clone()).expect("wake");
    host.submit(SchedulerCommand::RequestSlot {
        thread_id: thread_id.clone(),
        driver: "mock".to_owned(),
        model: "mock".to_owned(),
    })
    .expect("slot");
    assert!(!dispatch.decisions.lock().expect("lock").is_empty());
    host.shutdown();
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn scheduler_host_reschedules_timer_when_retry_deadline_moves_earlier() {
    let (host, clock, timer, pool, _dispatch, wake_rx, ids) =
        host_fixture(SchedulerConfig::new(1, Vec::new()));
    let thread_id = ids.next_thread_id();
    host.submit(SchedulerCommand::RegisterThread {
        thread_id: thread_id.clone(),
        parent: None,
        base_priority: 128,
        internal: false,
        ephemeral: false,
    })
    .expect("register");
    host.submit(SchedulerCommand::ScheduleRetry {
        thread_id: thread_id.clone(),
        next_attempt_at_ms: 2_000,
        error: "first".to_owned(),
    })
    .expect("first retry");
    host.submit(SchedulerCommand::ScheduleRetry {
        thread_id: thread_id.clone(),
        next_attempt_at_ms: 1_050,
        error: "second".to_owned(),
    })
    .expect("reschedule retry");
    // Advance manually to the new deadline and notify the timer thread.
    clock.set_ms(1_050);
    timer.notify_time_changed();
    assert_eq!(
        wake_rx
            .recv_timeout(RECV_TIMEOUT)
            .expect("wake at new deadline"),
        thread_id
    );
    // Advancing to the original later deadline must not produce a second wake.
    // INV-MOD-4: the superseded timer generation's late event is discarded.
    clock.set_ms(2_000);
    timer.notify_time_changed();
    assert!(matches!(
        wake_rx.recv_timeout(Duration::from_millis(30)),
        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected)
    ));
    host.shutdown();
    timer.shutdown();
    pool.shutdown();
}

#[test]
fn scheduler_host_shutdown_joins_and_is_idempotent() {
    let (host, _clock, timer, pool, _dispatch, _wake_rx, ids) =
        host_fixture(SchedulerConfig::new(1, Vec::new()));
    let clone = host.clone();
    let thread_id = ids.next_thread_id();
    clone
        .submit(SchedulerCommand::RegisterThread {
            thread_id,
            parent: None,
            base_priority: 128,
            internal: false,
            ephemeral: false,
        })
        .expect("register");
    host.shutdown();
    host.shutdown();
    assert!(clone.is_shutdown());
    assert!(matches!(
        clone.submit(SchedulerCommand::RetryDue),
        Err(HostError::Closed)
    ));
    // Dropping the last handle after shutdown is safe.
    drop(host);
    drop(clone);
    timer.shutdown();
    pool.shutdown();
}
