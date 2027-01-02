//! Thread close convergence, cascade execution, and ephemeral retirement.
//!
//! Spec: docs/architecture/kernel.md (INV-BOT-1..4)

use crate::core::Core;
use crate::error::KernelError;
use agos_bot::{BotThreadHost, CloseOp, CloseRequest};
use agos_domain::ThreadId;
use agos_scheduler::SchedulerCommand;
use agos_thread::LifecycleState;

impl Core {
    pub(crate) fn terminate_thread(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
    ) -> Result<(), KernelError> {
        let plan = {
            let directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            directory.plan_terminate(thread_id)
        };
        for entry in plan.entries {
            let mut request = CloseRequest::from_entry(&entry);
            if let Some(reason) = &reason {
                request = request.with_reason(reason.clone());
            }
            self.close_thread(request);
        }
        Ok(())
    }

    pub(crate) fn delete_thread(
        &self,
        thread_id: &ThreadId,
        reason: Option<String>,
    ) -> Result<(), KernelError> {
        let plan = {
            let directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            directory.plan_delete(thread_id)
        };
        for entry in plan.entries {
            let mut request = CloseRequest::from_entry(&entry);
            if let Some(reason) = &reason {
                request = request.with_reason(reason.clone());
            }
            self.close_thread(request);
        }
        Ok(())
    }

    pub(crate) fn close_durable_thread(&self, request: &CloseRequest) {
        let thread_id = request.thread_id.clone();
        let Some(meta) = self.thread_meta(&thread_id) else {
            return;
        };
        if meta.kind.is_ephemeral() {
            self.close_ephemeral_subtree(&thread_id);
            return;
        }
        match request.op {
            CloseOp::Terminate => {
                if meta.status != LifecycleState::Active {
                    return;
                }
                if let Some(thread) = self.registry_get(&thread_id) {
                    thread.fence_in_flight();
                }
                for runtime in self.extension_runtimes() {
                    let _ = runtime.cancel_thread_work(
                        &thread_id,
                        request.reason.as_deref().unwrap_or("terminated"),
                        false,
                    );
                }
                let _ = self.plugin_cancel_thread_work(
                    &thread_id,
                    request.reason.as_deref().unwrap_or("terminated"),
                    false,
                );
                if let Some(thread) = self.registry_get(&thread_id) {
                    if agos_thread::in_lane_of(&thread_id) {
                        thread.terminate(request.reason.clone());
                    } else {
                        thread.terminate_and_wait(request.reason.clone());
                    }
                }
                self.scheduler_submit_lossy(SchedulerCommand::Cancel {
                    thread_id: thread_id.clone(),
                });
                {
                    let mut directory = self
                        .directory
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    directory.set_thread_status(&thread_id, LifecycleState::Terminated);
                }
                self.converge_closed(&[thread_id]);
            }
            CloseOp::Delete => {
                if meta.status == LifecycleState::Deleted {
                    return;
                }
                if let Some(thread) = self.registry_get(&thread_id) {
                    thread.fence_in_flight();
                }
                for runtime in self.extension_runtimes() {
                    let _ = runtime.cancel_thread_work(
                        &thread_id,
                        request.reason.as_deref().unwrap_or("deleted"),
                        false,
                    );
                }
                let _ = self.plugin_cancel_thread_work(
                    &thread_id,
                    request.reason.as_deref().unwrap_or("deleted"),
                    false,
                );
                let bot_deleted = self.bot_deleted(&meta.bot_id);
                if let Some(thread) = self.registry_get(&thread_id) {
                    if agos_thread::in_lane_of(&thread_id) {
                        if bot_deleted && meta.status == LifecycleState::Active {
                            thread.delete_tombstone(request.reason.clone());
                        } else {
                            thread.delete(request.reason.clone());
                        }
                    } else if bot_deleted && meta.status == LifecycleState::Active {
                        thread.delete_tombstone_and_wait(request.reason.clone());
                    } else {
                        thread.delete_and_wait(request.reason.clone());
                    }
                }
                self.scheduler_submit_lossy(SchedulerCommand::Cancel {
                    thread_id: thread_id.clone(),
                });
                {
                    let mut directory = self
                        .directory
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    directory.set_thread_status(&thread_id, LifecycleState::Deleted);
                }
                self.converge_closed(&[thread_id]);
            }
        }
    }

    pub(crate) fn close_ephemeral_subtree(&self, thread_id: &ThreadId) -> Vec<ThreadId> {
        let ids = {
            let directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let subtree = directory.subtree(thread_id);
            if subtree.is_empty() {
                vec![thread_id.clone()]
            } else {
                subtree
            }
        };
        let mut retired = Vec::new();
        for id in ids.into_iter().rev() {
            if self.retire_ephemeral_id(&id) {
                retired.push(id);
            }
        }
        if !retired.is_empty() {
            self.converge_closed(&retired);
        }
        retired
    }

    pub(crate) fn retire_ephemeral_id(&self, thread_id: &ThreadId) -> bool {
        let Some(meta) = self.thread_meta(thread_id) else {
            return false;
        };
        if !meta.kind.is_ephemeral() {
            return false;
        }
        // Remove the directory node first: non-leaf/unknown ephemeral nodes must
        // fail without changing thread lifecycle, active work, or subscriptions.
        let removed = {
            let mut directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            directory.remove_thread(thread_id)
        };
        if !removed {
            return false;
        }
        let thread = self.registry_get(thread_id);
        if let Some(thread) = &thread {
            thread.fence_in_flight();
            thread.cancel_active_token();
            thread.notify_ephemeral_retired();
            for subscription in self.take_subscriptions(thread_id) {
                thread.unsubscribe(&subscription);
            }
        }
        for runtime in self.extension_runtimes() {
            let _ = runtime.cancel_thread_work(thread_id, "thread retired", false);
        }
        let _ = self.plugin_cancel_thread_work(thread_id, "thread retired", false);
        self.scheduler_submit_lossy(SchedulerCommand::Cancel {
            thread_id: thread_id.clone(),
        });
        self.registry_remove(thread_id);
        true
    }

    pub(crate) fn retire_thread_internal(&self, thread_id: &ThreadId) -> Result<(), KernelError> {
        if self.retire_ephemeral_id(thread_id) {
            self.converge_closed(std::slice::from_ref(thread_id));
        }
        Ok(())
    }

    fn converge_closed(&self, closed: &[ThreadId]) {
        for runtime in self.extension_runtimes() {
            let _ = runtime.converge_closed_threads(closed);
        }
        self.plugin_converge_closed_threads(closed);
        for thread_id in closed {
            if let Some(meta) = self.thread_meta(thread_id) {
                self.plugin_thread_closed(&meta.bot_id, thread_id);
            }
        }
    }
}

impl BotThreadHost for Core {
    fn close_thread(&self, request: CloseRequest) {
        self.close_durable_thread(&request);
    }
}
