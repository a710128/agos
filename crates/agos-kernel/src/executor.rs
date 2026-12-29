//! Shared elastic execution pool for Thread lanes, model work, and tool work.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use agos_thread::TaskExecutor;

struct Job {
    _name: String,
    task: Box<dyn FnOnce() + Send + 'static>,
}

struct PoolState {
    queue: VecDeque<Job>,
    idle: usize,
    shutdown: bool,
}

struct Shared {
    state: Mutex<PoolState>,
    cv: Condvar,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

/// Elastic shared thread pool. Workers are reused and spawned on demand so a
/// blocked model/tool/subscriber task never starves Thread lanes or scheduling.
#[derive(Clone)]
pub(crate) struct SharedExecutor {
    shared: Arc<Shared>,
}

impl SharedExecutor {
    pub(crate) fn new() -> Self {
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(PoolState {
                    queue: VecDeque::new(),
                    idle: 0,
                    shutdown: false,
                }),
                cv: Condvar::new(),
                handles: Mutex::new(Vec::new()),
            }),
        }
    }

    fn spawn_worker(&self) {
        let shared = Arc::clone(&self.shared);
        let handle = thread::Builder::new()
            .name("agos-shared-worker".to_owned())
            .spawn(move || worker_loop(shared))
            .expect("spawning shared worker");
        let mut handles = self
            .shared
            .handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        handles.retain(|handle| !handle.is_finished());
        handles.push(handle);
    }

    pub(crate) fn shutdown(&self) {
        {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.shutdown = true;
            state.queue.clear();
        }
        self.shared.cv.notify_all();
        let handles = {
            let mut guard = self
                .shared
                .handles
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl TaskExecutor for SharedExecutor {
    fn spawn(&self, name: String, task: Box<dyn FnOnce() + Send + 'static>) {
        let should_spawn = {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if state.shutdown {
                return;
            }
            state.queue.push_back(Job { _name: name, task });
            if state.idle > 0 {
                self.shared.cv.notify_one();
            }
            // One idle worker can only pick one queued job at a time. Reserve
            // an existing idle worker per job and spawn an extra worker when
            // the queue has more jobs than currently idle workers (otherwise
            // rapid concurrent spawns while idle>0 can leave FIFO backlog jobs
            // without workers when workers block on further tasks).
            state.queue.len() > state.idle
        };
        if should_spawn {
            self.spawn_worker();
        }
    }
}

fn worker_loop(shared: Arc<Shared>) {
    loop {
        let job = {
            let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(job) = state.queue.pop_front() {
                    break Some(job);
                }
                if state.shutdown {
                    break None;
                }
                state.idle += 1;
                state = shared
                    .cv
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
                state.idle = state.idle.saturating_sub(1);
            }
        };
        let Some(job) = job else {
            break;
        };
        (job.task)();
    }
}
