//! Shared task execution port injected by the kernel.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/kernel.md
//!
//! `agos-thread` never creates operating-system threads, performs I/O, sleeps,
//! or reads the wall clock directly. Lane draining, model work, tool work, and
//! subscriber delivery are all dispatched through this port.

/// Shared executor used to drain per-thread lanes and run blocking work.
pub trait TaskExecutor: Send + Sync {
    /// Spawn `task` on the shared execution pool with a diagnostic name.
    fn spawn(&self, name: String, task: Box<dyn FnOnce() + Send + 'static>);
}
