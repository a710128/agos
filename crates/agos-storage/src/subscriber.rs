//! Best-effort asynchronous storage subscriber implementing the domain contract.
//!
//! Spec: docs/architecture/persistence.md

use std::sync::Arc;

use agos_domain::{ThreadEventDelivery, ThreadSubscriber};

use crate::Storage;

/// Storage subscriber receiving durable Thread batches asynchronously.
#[derive(Clone)]
pub struct StorageSubscriber {
    storage: Storage,
    diagnostics: Arc<std::sync::Mutex<Vec<String>>>,
}

impl StorageSubscriber {
    /// Construct a subscriber writing batches to `storage`.
    pub fn new(storage: Storage) -> Self {
        Self {
            storage,
            diagnostics: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    /// Borrow the underlying storage handle.
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Recent persistence failure diagnostics (best effort, never blocks Threads).
    pub fn diagnostics(&self) -> Vec<String> {
        self.diagnostics
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl ThreadSubscriber for StorageSubscriber {
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        if let Err(error) = self.storage.append_domain_batch(&delivery.batch) {
            let mut diagnostics = self.diagnostics.lock().unwrap_or_else(|p| p.into_inner());
            if diagnostics.len() >= 64 {
                diagnostics.remove(0);
            }
            diagnostics.push(format!(
                "storage batch persist failed for thread {}: {error}",
                delivery.batch.thread_id
            ));
        }
    }
}
