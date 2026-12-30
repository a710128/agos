//! Cooperative, pure-`std` cancellation token shared across model callers.
//!
//! Spec: docs/architecture/models.md

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

type CancelCallback = Box<dyn FnOnce() + Send + Sync + 'static>;

#[derive(Default)]
struct CancelState {
    cancelled: AtomicBool,
    callbacks: Mutex<Vec<CancelCallback>>,
}

/// Cooperative cancellation token shared by a caller and an in-flight model request.
///
/// The token is a pure-`std` atomic flag plus one-shot callbacks: it never
/// spawns threads, sleeps, blocks, or depends on an async runtime. All clones
/// observe the same state, `cancel()` is non-blocking and idempotent, and
/// callbacks registered after cancellation run immediately.
#[derive(Clone, Default)]
pub struct CancellationToken {
    state: Arc<CancelState>,
}

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl CancellationToken {
    /// Create a fresh, uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation; all clones observe the cancelled state.
    ///
    /// Registered callbacks are taken and invoked outside the internal lock so
    /// callbacks may safely call back into the token. A callback panic is
    /// isolated so remaining callbacks and the caller still proceed.
    pub fn cancel(&self) {
        if self.state.cancelled.swap(true, Ordering::SeqCst) {
            return;
        }
        let callbacks = {
            let mut guard = self
                .state
                .callbacks
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for callback in callbacks {
            let _ = catch_unwind(AssertUnwindSafe(callback));
        }
    }

    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::SeqCst)
    }

    /// Register a one-shot callback invoked when cancellation is requested.
    ///
    /// If the token is already cancelled the callback runs immediately.
    pub fn on_cancel<F>(&self, callback: F)
    where
        F: FnOnce() + Send + Sync + 'static,
    {
        if self.is_cancelled() {
            callback();
            return;
        }
        let mut guard = self
            .state
            .callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.is_cancelled() {
            drop(guard);
            callback();
            return;
        }
        guard.push(Box::new(callback));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn inv_model_5_cancellation_is_shared_idempotent_and_notifies_callbacks_once() {
        // INV-MODEL-5: cooperative cancellation state is shared across clones;
        // callbacks fire once when cancelled and late callbacks run immediately.
        let token = CancellationToken::new();
        let clone = token.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let first = Arc::clone(&calls);
        token.on_cancel(move || {
            first.fetch_add(1, Ordering::SeqCst);
        });
        let second = Arc::clone(&calls);
        token.on_cancel(move || {
            second.fetch_add(1, Ordering::SeqCst);
        });
        let panicking = Arc::clone(&calls);
        token.on_cancel(move || {
            panicking.fetch_add(1, Ordering::SeqCst);
            panic!("callback panics are isolated");
        });
        let late = Arc::clone(&calls);
        assert!(!clone.is_cancelled());
        clone.cancel();
        assert!(token.is_cancelled());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        token.cancel();
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        token.on_cancel(move || {
            late.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }
}
