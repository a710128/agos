//! Thread close convergence, cascade execution, and ephemeral retirement.
//!
//! Spec: docs/architecture/kernel.md (INV-BOT-1..4)

use crate::core::Core;
use crate::error::KernelError;
use agos_bot::{BotThreadHost, CloseOp, CloseRequest};
use agos_domain::{BotId, ThreadId};
use agos_scheduler::SchedulerCommand;
use agos_thread::LifecycleState;
use std::collections::BTreeMap;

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
            if let Some(bot_id) = self.retire_ephemeral_id(&id) {
                retired.push((id, bot_id));
            }
        }
        if !retired.is_empty() {
            self.converge_closed_pairs(&retired);
        }
        retired.into_iter().map(|(id, _)| id).collect()
    }

    pub(crate) fn retire_ephemeral_id(&self, thread_id: &ThreadId) -> Option<BotId> {
        let meta = self.thread_meta(thread_id)?;
        if !meta.kind.is_ephemeral() {
            return None;
        }
        // Capture the owning Bot before removing the directory node so converge
        // and plugin mask cleanup still run for ephemeral threads.
        let bot_id = meta.bot_id;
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
            return None;
        }
        let thread = self.registry_get(thread_id);
        if let Some(thread) = &thread {
            thread.fence_in_flight();
            thread.cancel_active_token();
        }
        // Cancel extension/plugin work before observation hooks so shutdown
        // ordering matches durable closes.
        for runtime in self.extension_runtimes() {
            let _ = runtime.cancel_thread_work(thread_id, "thread retired", false);
        }
        let _ = self.plugin_cancel_thread_work_for_bot(&bot_id, thread_id, "thread retired", false);
        self.scheduler_submit_lossy(SchedulerCommand::Cancel {
            thread_id: thread_id.clone(),
        });
        if let Some(thread) = &thread {
            thread.notify_ephemeral_retired();
            for subscription in self.take_subscriptions(thread_id) {
                thread.unsubscribe(&subscription);
            }
        }
        self.registry_remove(thread_id);
        Some(bot_id)
    }

    pub(crate) fn retire_thread_internal(&self, thread_id: &ThreadId) -> Result<(), KernelError> {
        if let Some(bot_id) = self.retire_ephemeral_id(thread_id) {
            self.converge_closed_pairs(&[(thread_id.clone(), bot_id)]);
        }
        Ok(())
    }

    pub(crate) fn converge_closed_pairs(&self, closed: &[(ThreadId, BotId)]) {
        let ids: Vec<ThreadId> = closed.iter().map(|(id, _)| id.clone()).collect();
        for runtime in self.extension_runtimes() {
            let _ = runtime.converge_closed_threads(&ids);
        }
        let mut by_bot: BTreeMap<BotId, Vec<ThreadId>> = BTreeMap::new();
        for (thread_id, bot_id) in closed {
            by_bot
                .entry(bot_id.clone())
                .or_default()
                .push(thread_id.clone());
        }
        for (bot_id, threads) in by_bot {
            self.plugin_converge_closed_threads_for_bot(&bot_id, &threads);
            for thread_id in &threads {
                self.plugin_thread_closed(&bot_id, thread_id);
            }
        }
    }

    fn converge_closed(&self, closed: &[ThreadId]) {
        let pairs: Vec<(ThreadId, BotId)> = closed
            .iter()
            .filter_map(|thread_id| {
                self.thread_meta(thread_id)
                    .map(|meta| (thread_id.clone(), meta.bot_id))
            })
            .collect();
        self.converge_closed_pairs(&pairs);
    }
}

impl BotThreadHost for Core {
    fn close_thread(&self, request: CloseRequest) {
        self.close_durable_thread(&request);
    }
}
