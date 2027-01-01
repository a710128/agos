//! Shared bounded execution pool with panic isolation and graceful shutdown.
//!
//! Spec: docs/architecture/scheduler.md

use std::any::Any;
use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

/// Error returned by [`ExecutionPool::try_spawn`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnError {
    /// The pool has been shut down or is shutting down.
    Closed,
    /// The bounded queue has no free slot.
    QueueFull,
}

impl std::fmt::Display for SpawnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed => "execution pool is closed",
            Self::QueueFull => "execution pool queue is full",
        })
    }
}

impl std::error::Error for SpawnError {}

type Task = Box<dyn FnOnce() + Send + 'static>;

struct PoolInner {
    queue: VecDeque<Task>,
    accepting: bool,
    queue_capacity: Option<usize>,
}

struct PoolShared {
    inner: Mutex<PoolInner>,
    has_work: Condvar,
    panic_count: AtomicU64,
}

/// Shared fixed-size worker pool.
///
/// Tasks are submitted as closures; fire-and-forget [`ExecutionPool::spawn`]
/// drops work silently once closed, while [`ExecutionPool::try_spawn`] reports
/// [`SpawnError::Closed`] / [`SpawnError::QueueFull`]. Worker task panics are
/// caught, counted, and isolated so the worker continues serving.
pub struct ExecutionPool {
    shared: Arc<PoolShared>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    shutdown_requested: AtomicBool,
}

impl ExecutionPool {
    /// Create a pool with `workers` worker threads and an unbounded queue.
    pub fn new(workers: usize) -> Self {
        Self::build(workers, None)
    }

    /// Create a pool with `workers` worker threads and a bounded queue.
    pub fn with_queue_capacity(workers: usize, queue_capacity: usize) -> Self {
        Self::build(workers, Some(queue_capacity))
    }

    fn build(workers: usize, queue_capacity: Option<usize>) -> Self {
        let worker_count = workers.max(1);
        let shared = Arc::new(PoolShared {
            inner: Mutex::new(PoolInner {
                queue: VecDeque::new(),
                accepting: true,
                queue_capacity,
            }),
            has_work: Condvar::new(),
            panic_count: AtomicU64::new(0),
        });
        let mut handles = Vec::with_capacity(worker_count);
        for index in 0..worker_count {
            let shared_clone = Arc::clone(&shared);
            let handle = thread::Builder::new()
                .name(format!("agos-pool-{index}"))
                .spawn(move || worker_loop(&shared_clone))
                .expect("spawn execution pool worker");
            handles.push(handle);
        }
        Self {
            shared,
            workers: Mutex::new(handles),
            shutdown_requested: AtomicBool::new(false),
        }
    }

    /// Submit a task fire-and-forget; silently drops it if closed or full.
    pub fn spawn<F>(&self, task: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let _ = self.enqueue(Box::new(task));
    }

    /// Submit a task and report closure/backpressure errors to the caller.
    pub fn try_spawn<F>(&self, task: F) -> Result<(), SpawnError>
    where
        F: FnOnce() + Send + 'static,
    {
        self.enqueue(Box::new(task))
    }

    fn enqueue(&self, task: Task) -> Result<(), SpawnError> {
        let mut inner = self
            .shared
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !inner.accepting {
            return Err(SpawnError::Closed);
        }
        if let Some(capacity) = inner.queue_capacity
            && inner.queue.len() >= capacity
        {
            return Err(SpawnError::QueueFull);
        }
        inner.queue.push_back(task);
        drop(inner);
        self.shared.has_work.notify_one();
        Ok(())
    }

    /// Number of tasks that panicked inside workers.
    pub fn panic_count(&self) -> u64 {
        self.shared.panic_count.load(Ordering::SeqCst)
    }

    /// Stop accepting tasks, drain queued work, and join all workers.
    ///
    /// Idempotent and safe to call from outside worker threads.
    pub fn shutdown(&self) {
        if self.shutdown_requested.swap(true, Ordering::SeqCst) {
            return;
        }
        {
            let mut inner = self
                .shared
                .inner
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            inner.accepting = false;
        }
        self.shared.has_work.notify_all();
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl Drop for ExecutionPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn worker_loop(shared: &Arc<PoolShared>) {
    loop {
        let task = {
            let mut inner = shared.inner.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(task) = inner.queue.pop_front() {
                    break Some(task);
                }
                if !inner.accepting {
                    break None;
                }
                inner = shared
                    .has_work
                    .wait(inner)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        };
        let Some(task) = task else {
            return;
        };
        let outcome: Result<(), Box<dyn Any + Send>> = panic::catch_unwind(AssertUnwindSafe(task));
        if outcome.is_err() {
            shared.panic_count.fetch_add(1, Ordering::SeqCst);
        }
    }
}
