//! Bot/Thread/Fork creation and bot lifecycle events.
//!
//! Spec: docs/architecture/kernel.md

use crate::core::Core;
use crate::error::KernelError;
use crate::kernel::BotCreateSpec;
use agos_bot::{
    BotCascadeStep, BotRecord, BotStatus, BotThreadHost, CloseRequest, ThreadKind, ThreadMeta,
    bot_deleted_batch,
};
use agos_domain::{BotId, PluginId, ThreadId, ThreadOrigin};
use agos_model::ModelDriver;
use agos_scheduler::SchedulerCommand;
use agos_thread::{
    Durability, ForkError, ForkOptions, ForkPoint, HookHost, Ownership, PriorityPolicy, TaskOrigin,
    TaskSpec, Thread, ThreadConfig, ThreadEnv, ThreadHost, ToolPolicy,
};
use std::sync::Arc;

impl Core {
    pub(crate) fn create_bot_internal(
        self: &Arc<Self>,
        name: Option<String>,
        priority: Option<u8>,
    ) -> Result<BotId, KernelError> {
        let plugins = self.default_plugins();
        self.create_bot_spec_internal(BotCreateSpec {
            name,
            priority,
            plugins,
        })
    }

    pub(crate) fn create_bot_spec_internal(
        self: &Arc<Self>,
        spec: BotCreateSpec,
    ) -> Result<BotId, KernelError> {
        self.ensure_recovering_or_running()?;
        let bot_id = self.ids.next_bot_id();
        let lock = self.bot_admin_lock(&bot_id);
        let _guard = lock.lock();
        let plugins = if spec.plugins.is_empty() {
            self.default_plugins()
        } else {
            spec.plugins
        };
        let now = self.now();
        let set = self.open_bot_plugins_create(&bot_id, &plugins, now)?;
        let registrations: Vec<_> = set
            .plugins
            .iter()
            .map(|instance| instance.registration.clone())
            .collect();
        let record = BotRecord::with_profile(
            bot_id.clone(),
            spec.name,
            spec.priority.unwrap_or(agos_bot::DEFAULT_BOT_PRIORITY),
        )
        .with_plugins(registrations);
        if let Err(error) = self.stage_bot(record.clone()) {
            for instance in set.plugins.iter().rev() {
                self.deactivate_instance(&bot_id, instance, "bot creation rollback");
                self.abort_opened_instance(
                    &bot_id,
                    instance,
                    crate::plugins::ShutdownReason::BotDeleted,
                );
            }
            return Err(error);
        }
        self.install_bot_plugin_set(bot_id.clone(), set);
        if let Err(error) =
            self.startup_bot_plugins(&bot_id, &self.plugin_set_for_bot(&bot_id), now)
        {
            self.rollback_created_bot(&bot_id);
            return Err(error);
        }
        if let Err(error) = self.publish_bot_created(&record) {
            self.rollback_created_bot(&bot_id);
            return Err(error);
        }
        Ok(bot_id)
    }

    fn rollback_created_bot(&self, bot_id: &BotId) {
        let set = self.plugin_set_for_bot(bot_id);
        for instance in set.plugins.iter().rev() {
            self.deactivate_instance(bot_id, instance, "bot creation rollback");
        }
        let _ =
            self.shutdown_bot_plugins_reverse(bot_id, crate::plugins::ShutdownReason::BotDeleted);
        for runtime in self.extension_runtimes() {
            let _ = runtime.bot_deleted(bot_id);
        }
        {
            let mut directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            directory.mark_bot_deleted(bot_id);
        }
        self.bots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(bot_id);
    }

    pub(crate) fn enqueue_bot_event_checked(
        &self,
        batch: agos_domain::BotEventBatch,
    ) -> Result<(), KernelError> {
        match self.enqueue.enqueue_bot(batch) {
            Ok(agos_storage::EnqueueOutcome::Accepted) => Ok(()),
            Ok(agos_storage::EnqueueOutcome::DroppedDegraded) => {
                Err(KernelError::Storage(agos_storage::StorageError::Conflict(
                    "bot event dropped because bot storage is degraded".to_owned(),
                )))
            }
            Ok(agos_storage::EnqueueOutcome::DroppedQueueFull) => {
                Err(KernelError::Storage(agos_storage::StorageError::Conflict(
                    "bot event dropped because storage queue is full".to_owned(),
                )))
            }
            Err(agos_storage::StorageError::Closed) => Ok(()),
            Err(error) => Err(KernelError::Storage(error)),
        }
    }

    fn publish_bot_created(&self, record: &BotRecord) -> Result<(), KernelError> {
        let now = self.now();
        let batch = record
            .created_batch(now)
            .map_err(|error| KernelError::Batch(error.to_string()))?;
        self.enqueue_bot_event_checked(batch)
    }

    fn stage_bot(&self, record: BotRecord) -> Result<(), KernelError> {
        let bot_id = record.bot_id.clone();
        if self.bot_record(&bot_id).is_some() {
            return Err(KernelError::Conflict(format!(
                "bot {bot_id} already exists"
            )));
        }
        // Notify extension runtimes before publishing lifecycle state; a failing
        // runtime rejects creation and compensates previously notified runtimes.
        let mut notified: Vec<Arc<dyn agos_thread::ExtensionRuntime>> = Vec::new();
        for runtime in self.extension_runtimes() {
            if let Err(error) = runtime.bot_created(&bot_id) {
                for previous in notified.into_iter().rev() {
                    let _ = previous.bot_deleted(&bot_id);
                }
                return Err(KernelError::Extension(error));
            }
            notified.push(runtime);
        }
        {
            let mut directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Err(error) = directory.register_bot(record.clone()) {
                for runtime in notified.into_iter().rev() {
                    let _ = runtime.bot_deleted(&bot_id);
                }
                return Err(KernelError::from(error));
            }
        }
        self.bots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(bot_id.clone(), record);
        Ok(())
    }

    pub(crate) fn create_root_thread(
        self: &Arc<Self>,
        bot_id: &BotId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<ThreadId, KernelError> {
        self.ensure_recovering_or_running()?;
        let (bot_priority, generation) = {
            let lock = self.bot_lifecycle_lock(bot_id);
            let _guard = lock.lock();
            let bot = self.bot_record(bot_id).ok_or(KernelError::NotFound)?;
            if bot.is_deleted() {
                return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
            }
            (bot.priority, self.bot_generation(bot_id))
        };
        let thread_id = self.ids.next_thread_id();
        let base_priority = priority.unwrap_or(bot_priority);
        let config = self.root_config(
            bot_id.clone(),
            thread_id.clone(),
            title,
            base_priority,
            bot_priority,
            Arc::clone(&self.main_driver) as Arc<dyn ModelDriver>,
        );
        let thread = match Thread::try_new_root(config) {
            Ok(thread) => thread,
            Err(error) => {
                self.cleanup_failed_thread_creation(bot_id, &thread_id, None);
                return Err(error.into());
            }
        };
        let meta = ThreadMeta::root(bot_id.clone(), thread_id.clone(), base_priority);
        let registration = {
            let lock = self.bot_lifecycle_lock(bot_id);
            let _guard = lock.lock();
            self.ensure_bot_admission(bot_id, generation)
                .and_then(|()| self.register_new_thread(thread.clone(), meta, None, false, false))
        };
        if let Err(error) = registration {
            self.cleanup_failed_thread_creation(bot_id, &thread_id, Some(&thread));
            return Err(error);
        }
        Ok(thread_id)
    }

    fn ensure_bot_admission(
        &self,
        bot_id: &BotId,
        expected_generation: u64,
    ) -> Result<(), KernelError> {
        let bot = self.bot_record(bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
        }
        if self.bot_generation(bot_id) != expected_generation {
            return Err(KernelError::Conflict(
                "plugin generation changed during thread creation".to_owned(),
            ));
        }
        Ok(())
    }

    fn validate_fork_target(
        &self,
        bot_id: &BotId,
        source_id: &ThreadId,
        durability: Durability,
        ownership: Ownership,
    ) -> Result<ThreadMeta, KernelError> {
        let bot = self.bot_record(bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
        }
        let source_meta = self
            .thread_meta(source_id)
            .ok_or(KernelError::Fork(ForkError::SourceUnavailable))?;
        if source_meta.bot_id != *bot_id {
            return Err(KernelError::Fork(ForkError::InvalidOptions(
                "cross-bot fork".to_owned(),
            )));
        }
        let detached_ephemeral =
            durability == Durability::Ephemeral && ownership == Ownership::BotRootDetached;
        if source_meta.status != agos_thread::LifecycleState::Active && !detached_ephemeral {
            return Err(KernelError::Fork(ForkError::SourceUnavailable));
        }
        if durability == Durability::Durable && source_meta.kind.is_ephemeral() {
            return Err(KernelError::Fork(ForkError::InvalidOptions(
                "durable fork requires a persisted source thread".to_owned(),
            )));
        }
        if durability == Durability::Durable && ownership == Ownership::BotRootDetached {
            return Err(KernelError::Fork(ForkError::InvalidOptions(
                "durable detached tasks are unsupported: task metadata is not persisted; use Ephemeral"
                    .to_owned(),
            )));
        }
        Ok(source_meta)
    }

    pub(crate) fn fork_thread_from_lane(
        self: &Arc<Self>,
        source: ThreadId,
        options: ForkOptions,
    ) -> Result<ThreadId, KernelError> {
        self.ensure_recovering_or_running()?;
        if agos_thread::in_lane_of(&source) {
            return Err(KernelError::Reentrant);
        }
        let mut options = options;
        let source_thread = self
            .registry_get(&source)
            .ok_or(KernelError::Fork(ForkError::SourceUnavailable))?;
        // Every fork defaults to inheriting the source's effective tool policy;
        // visible tools stay identical and only dispatch authorization narrows.
        if options.tool_policy == ToolPolicy::All {
            let source_policy = source_thread.task_context().tool_policy;
            if source_policy != ToolPolicy::All {
                options.tool_policy = source_policy;
            }
        }
        let meta = self
            .thread_meta(&source)
            .ok_or(KernelError::Fork(ForkError::SourceUnavailable))?;
        {
            let lock = self.bot_lifecycle_lock(&meta.bot_id);
            let _guard = lock.lock();
            self.validate_fork_target(
                &meta.bot_id,
                &source,
                options.durability,
                options.ownership,
            )?;
        }
        let source_driver = source_thread.driver();
        // Capture waits on the source lane; never hold the Bot gate while
        // waiting for a lane (lane hooks may call controlled host actions).
        let point = source_thread.capture_fork_point_via_lane();
        self.create_fork_from_point(point, options, None, source_driver, false, false, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_fork_from_point(
        self: &Arc<Self>,
        point: ForkPoint,
        options: ForkOptions,
        title: Option<String>,
        env_driver: Arc<dyn ModelDriver>,
        force_task: bool,
        internal: bool,
        created_by_plugin: Option<PluginId>,
    ) -> Result<ThreadId, KernelError> {
        let bot_id = point.bot.clone();
        let source_id = point.source.clone();
        let durability = options.durability;
        let ownership = options.ownership;
        let task_tag = options.task_tag.clone();
        let (source_meta, generation) = {
            let lock = self.bot_lifecycle_lock(&bot_id);
            let _guard = lock.lock();
            let source_meta =
                self.validate_fork_target(&bot_id, &source_id, durability, ownership)?;
            if let Some(source_thread) = self.registry_get(&source_id) {
                if source_thread.has_pending_preview() {
                    return Err(KernelError::Conflict(
                        "fork creation is not allowed while source observation preview is unsealed"
                            .to_owned(),
                    ));
                }
                if let Some(head) = &point.head
                    && !source_thread.has_committed_segment(head)
                {
                    return Err(KernelError::Conflict(
                        "fork point head is not a committed source segment".to_owned(),
                    ));
                }
            }
            (source_meta, self.bot_generation(&bot_id))
        };
        // Construction invokes Forking/ForkInit lifecycle hooks; keep the Bot
        // gate free so hooks can safely call host actions.
        let env = self.thread_env(env_driver);
        let thread_id = self.ids.next_thread_id();
        let thread = match Thread::from_fork_titled_owned_with_id(
            thread_id.clone(),
            point,
            options,
            env,
            title,
            created_by_plugin,
        ) {
            Ok(thread) => thread,
            Err(error) => {
                self.cleanup_failed_thread_creation(&bot_id, &thread_id, None);
                return Err(KernelError::Fork(error));
            }
        };
        let parent = match ownership {
            Ownership::SourceSubthread => Some(source_meta.thread_id.clone()),
            Ownership::BotRootDetached => None,
        };
        let has_tag = task_tag.is_some();
        let kind = if ownership == Ownership::BotRootDetached
            || has_tag
            || durability == Durability::Ephemeral
            || force_task
        {
            ThreadKind::Task {
                tag: task_tag,
                durability,
            }
        } else {
            ThreadKind::Subthread
        };
        let priority = thread.base_priority();
        let parent_for_meta = parent.clone();
        let meta = ThreadMeta {
            bot_id: bot_id.clone(),
            thread_id: thread_id.clone(),
            parent: parent_for_meta,
            priority,
            kind,
            status: agos_thread::LifecycleState::Active,
        };
        let registration = {
            let lock = self.bot_lifecycle_lock(&bot_id);
            let _guard = lock.lock();
            (|| {
                self.validate_fork_target(&bot_id, &source_id, durability, ownership)?;
                self.ensure_bot_admission(&bot_id, generation)?;
                self.register_new_thread(
                    Arc::clone(&thread),
                    meta,
                    parent,
                    internal || has_tag || force_task,
                    durability == Durability::Ephemeral,
                )
            })()
        };
        if let Err(error) = registration {
            self.cleanup_failed_thread_creation(&bot_id, &thread_id, Some(&thread));
            return Err(error);
        }
        Ok(thread_id)
    }

    pub(crate) fn spawn_task_thread_internal(
        self: &Arc<Self>,
        spec: TaskSpec,
    ) -> Result<ThreadId, KernelError> {
        self.spawn_task_thread_owned(spec, None)
    }

    pub(crate) fn spawn_task_thread_owned(
        self: &Arc<Self>,
        spec: TaskSpec,
        created_by_plugin: Option<PluginId>,
    ) -> Result<ThreadId, KernelError> {
        self.ensure_recovering_or_running()?;
        let bot = self.bot_record(&spec.bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!(
                "bot {} is deleted",
                spec.bot_id
            )));
        }
        match spec.origin {
            TaskOrigin::ForkFrom { source } => {
                if agos_thread::in_lane_of(&source) {
                    return Err(KernelError::Reentrant);
                }
                let source_thread = self
                    .registry_get(&source)
                    .ok_or(KernelError::Fork(ForkError::SourceUnavailable))?;
                let meta = self
                    .thread_meta(&source)
                    .ok_or(KernelError::Fork(ForkError::SourceUnavailable))?;
                if meta.bot_id != spec.bot_id {
                    return Err(KernelError::Conflict(
                        "task bot does not own the fork source".to_owned(),
                    ));
                }
                let detached_ephemeral = spec.options.durability == Durability::Ephemeral
                    && spec.options.ownership == Ownership::BotRootDetached;
                if source_thread.lifecycle_state() != agos_thread::LifecycleState::Active
                    && !detached_ephemeral
                {
                    return Err(KernelError::Fork(ForkError::SourceUnavailable));
                }
                {
                    let lock = self.bot_lifecycle_lock(&spec.bot_id);
                    let _guard = lock.lock();
                    self.validate_fork_target(
                        &spec.bot_id,
                        &source,
                        spec.options.durability,
                        spec.options.ownership,
                    )?;
                }
                // Lane capture waits on the source lane outside the Bot gate.
                let point = source_thread.capture_fork_point_via_lane();
                let mut options = spec.options;
                options.origin = ThreadOrigin::Automated;
                if options.tool_policy == ToolPolicy::All {
                    let source_policy = source_thread.task_context().tool_policy;
                    if source_policy != ToolPolicy::All {
                        options.tool_policy = source_policy;
                    }
                }
                // True forks inherit the source driver so provider/model/options
                // stay identical for prompt cache reuse unless explicitly overridden.
                let driver = options
                    .driver
                    .clone()
                    .unwrap_or_else(|| source_thread.driver());
                self.create_fork_from_point(
                    point,
                    options,
                    Some(spec.title),
                    driver,
                    true,
                    true,
                    created_by_plugin,
                )
            }
            TaskOrigin::Fresh => {
                let (bot_priority, generation) = {
                    let lock = self.bot_lifecycle_lock(&spec.bot_id);
                    let _guard = lock.lock();
                    let bot = self.bot_record(&spec.bot_id).ok_or(KernelError::NotFound)?;
                    if bot.is_deleted() {
                        return Err(KernelError::Conflict(format!(
                            "bot {} is deleted",
                            spec.bot_id
                        )));
                    }
                    (bot.priority, self.bot_generation(&spec.bot_id))
                };
                self.create_fresh_task(&spec, bot_priority, generation, created_by_plugin)
            }
        }
    }

    pub(crate) fn spawn_task_thread_at_internal(
        self: &Arc<Self>,
        point: ForkPoint,
        spec: TaskSpec,
    ) -> Result<ThreadId, KernelError> {
        self.spawn_task_thread_at_owned(point, spec, None)
    }

    pub(crate) fn spawn_task_thread_at_owned(
        self: &Arc<Self>,
        point: ForkPoint,
        spec: TaskSpec,
        created_by_plugin: Option<PluginId>,
    ) -> Result<ThreadId, KernelError> {
        self.ensure_recovering_or_running()?;
        if point.bot != spec.bot_id {
            return Err(KernelError::Conflict(
                "task bot does not own the fork source".to_owned(),
            ));
        }
        let bot = self.bot_record(&spec.bot_id).ok_or(KernelError::NotFound)?;
        if bot.is_deleted() {
            return Err(KernelError::Conflict(format!(
                "bot {} is deleted",
                spec.bot_id
            )));
        }
        let source_meta = self
            .thread_meta(&point.source)
            .ok_or(KernelError::Fork(ForkError::SourceUnavailable))?;
        if source_meta.bot_id != spec.bot_id {
            return Err(KernelError::Conflict(
                "task bot does not own the fork source".to_owned(),
            ));
        }
        let mut options = spec.options;
        options.origin = ThreadOrigin::Automated;
        let driver = options.driver.clone().unwrap_or_else(|| {
            self.registry_get(&point.source)
                .map(|thread| thread.driver())
                .unwrap_or_else(|| self.background_driver())
        });
        self.create_fork_from_point(
            point,
            options,
            Some(spec.title),
            driver,
            true,
            true,
            created_by_plugin,
        )
    }

    fn create_fresh_task(
        self: &Arc<Self>,
        spec: &TaskSpec,
        bot_priority: u8,
        generation: u64,
        created_by_plugin: Option<PluginId>,
    ) -> Result<ThreadId, KernelError> {
        let options = &spec.options;
        if options.durability == Durability::Durable {
            return Err(KernelError::Fork(ForkError::InvalidOptions(
                "durable detached tasks are unsupported: task metadata is not persisted; use Ephemeral"
                    .to_owned(),
            )));
        }
        let resolved_priority = match options.priority {
            PriorityPolicy::EqualSource => bot_priority,
            PriorityPolicy::LowFloor(floor) => floor.max(bot_priority),
            PriorityPolicy::Fixed(value) => value,
        };
        let thread_id = self.ids.next_thread_id();
        let driver = options
            .driver
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| self.background_driver());
        let mut config = self.root_config(
            spec.bot_id.clone(),
            thread_id.clone(),
            Some(spec.title.clone()),
            resolved_priority,
            bot_priority,
            driver,
        );
        config.origin = ThreadOrigin::Automated;
        config.durability = options.durability;
        config.ownership = Ownership::BotRootDetached;
        config.tool_policy = options.tool_policy.clone();
        config.task_tag = options.task_tag.clone();
        config.budgets = options.budgets.clone();
        config.created_by_plugin = created_by_plugin;
        let thread = match Thread::try_new_root(config) {
            Ok(thread) => thread,
            Err(error) => {
                self.cleanup_failed_thread_creation(&spec.bot_id, &thread_id, None);
                return Err(error.into());
            }
        };
        let meta = ThreadMeta::task(
            spec.bot_id.clone(),
            thread_id.clone(),
            None,
            resolved_priority,
            options.task_tag.clone(),
            options.durability,
        );
        let registration = {
            let lock = self.bot_lifecycle_lock(&spec.bot_id);
            let _guard = lock.lock();
            self.ensure_bot_admission(&spec.bot_id, generation)
                .and_then(|()| {
                    self.register_new_thread(
                        Arc::clone(&thread),
                        meta,
                        None,
                        true,
                        options.durability == Durability::Ephemeral,
                    )
                })
        };
        if let Err(error) = registration {
            self.cleanup_failed_thread_creation(&spec.bot_id, &thread_id, Some(&thread));
            return Err(error);
        }
        Ok(thread_id)
    }

    fn ensure_recovering_or_running(&self) -> Result<(), KernelError> {
        self.ensure_accepting()
    }

    fn root_config(
        self: &Arc<Self>,
        bot_id: BotId,
        thread_id: ThreadId,
        title: Option<String>,
        base_priority: u8,
        bot_priority: u8,
        driver: Arc<dyn ModelDriver>,
    ) -> ThreadConfig {
        let env = self.thread_env(Arc::clone(&driver));
        let host = Arc::clone(&env.host);
        let mut config = ThreadConfig::new(bot_id, thread_id, host, driver);
        config.title = title;
        config.parent_thread_id = None;
        config.base_priority = base_priority;
        config.bot_base_priority = bot_priority;
        config.origin = ThreadOrigin::User;
        config.durability = Durability::Durable;
        config.ownership = Ownership::BotRootDetached;
        config.max_model_retries = self.runtime_config.max_model_retries;
        config.env = env;
        config
    }

    pub(crate) fn thread_host_arc(self: &Arc<Self>) -> Arc<dyn ThreadHost> {
        Arc::clone(self) as Arc<dyn ThreadHost>
    }

    pub(crate) fn hook_host_arc(self: &Arc<Self>) -> Arc<dyn HookHost> {
        Arc::clone(self) as Arc<dyn HookHost>
    }

    pub(crate) fn thread_env(self: &Arc<Self>, driver: Arc<dyn ModelDriver>) -> ThreadEnv {
        ThreadEnv {
            host: self.thread_host_arc(),
            hook_host: Some(self.hook_host_arc()),
            hooks: self.thread_hooks(),
            driver,
            max_model_retries: self.runtime_config.max_model_retries,
        }
    }

    fn register_new_thread(
        self: &Arc<Self>,
        thread: Arc<Thread>,
        meta: ThreadMeta,
        parent: Option<ThreadId>,
        internal: bool,
        ephemeral: bool,
    ) -> Result<(), KernelError> {
        let thread_id = thread.id().clone();
        {
            let mut directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            directory.register_thread(meta)?;
        }
        self.registry_insert(Arc::clone(&thread));
        if let Err(error) = self.scheduler_submit(SchedulerCommand::RegisterThread {
            thread_id: thread_id.clone(),
            parent,
            base_priority: thread.base_priority(),
            internal,
            ephemeral,
        }) {
            self.registry_remove(&thread_id);
            let mut directory = self
                .directory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            directory.rollback_new_thread(&thread_id);
            return Err(error);
        }
        if !ephemeral {
            let _ = self.attach_storage_subscriber(&thread);
        }
        let _ = thread.publish_initial_batch();
        Ok(())
    }

    /// Clean up a thread that was constructed (and therefore ran plugin
    /// lifecycle hooks) but never admitted or registered. Removes masks,
    /// registry/subscription entries, and asks plugins to converge the failed
    /// thread id; plugin `Creating`/`Forking` side effects must be idempotent
    /// and cleanable via the data directory.
    fn cleanup_failed_thread_creation(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        thread: Option<&Arc<Thread>>,
    ) {
        if let Some(thread) = thread {
            for subscription in self.take_subscriptions(thread_id) {
                thread.unsubscribe(&subscription);
            }
        }
        self.registry_remove(thread_id);
        self.plugin_thread_closed(bot_id, thread_id);
        self.plugin_converge_closed_threads_for_bot(bot_id, std::slice::from_ref(thread_id));
    }

    pub(crate) fn delete_bot_internal(
        self: &Arc<Self>,
        bot_id: &BotId,
        reason: Option<String>,
    ) -> Result<(), KernelError> {
        self.ensure_accepting()?;
        let lock = self.bot_admin_lock(bot_id);
        // Admin lock is held through cascade and plugin shutdown so a
        // concurrent second delete waits and returns only after convergence.
        let _admin_guard = lock.lock();
        let plan = {
            let Some(record) = self.bot_record(bot_id) else {
                return Ok(());
            };
            if record.status == BotStatus::Deleted {
                return Ok(());
            }
            // Gate: reject new threads, forks, sends, spawns and host actions
            // for this bot immediately. Release the short gate before waiting
            // on any lane so ThreadClosed/TurnSettled hooks can call host
            // actions (admin lock is never acquired by lane hooks).
            let gate = self.bot_lifecycle_lock(bot_id);
            let _gate_guard = gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let plan = {
                let directory = self
                    .directory
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                directory.plan_delete_bot(bot_id)
            };
            if plan.is_empty() {
                return Ok(());
            }
            let now = self.now();
            let batch = bot_deleted_batch(bot_id.clone(), reason.clone(), now)
                .map_err(|error| KernelError::Batch(error.to_string()))?;
            self.enqueue_bot_event_checked(batch)?;
            {
                let mut directory = self
                    .directory
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                directory.mark_bot_deleted(bot_id);
            }
            {
                let mut bots = self
                    .bots
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(record) = bots.get_mut(bot_id) {
                    record.delete();
                }
            }
            plan
        };
        // Short gate is released before waiting on lanes and plugin lifecycle
        // callbacks. Deactivate every instance phase before cancelling owned
        // resources so lane hooks cannot create new side effects.
        self.mark_bot_instances_closing(bot_id);
        self.cancel_bot_plugin_work(bot_id);
        let _ = self.flush_storage();
        let mut first_error: Option<KernelError> = None;
        for runtime in self.extension_runtimes() {
            if let Err(error) = runtime.bot_deleted(bot_id)
                && first_error.is_none()
            {
                first_error = Some(KernelError::Extension(error));
            }
        }
        for step in plan.steps {
            if let BotCascadeStep::Thread(entry) = step {
                let request = CloseRequest::from_entry(&entry);
                let request = match &reason {
                    Some(reason) => request.with_reason(reason.clone()),
                    None => request,
                };
                self.close_thread(request);
            }
        }
        if let Err(error) =
            self.shutdown_bot_plugins(bot_id, crate::plugins::ShutdownReason::BotDeleted)
            && first_error.is_none()
        {
            first_error = Some(error);
        }
        // Bot gate rejects new work after convergence too.
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_bot::BotRecord;
    use agos_domain::{DeterministicIdGenerator, IdGenerator};
    use agos_model::{MockDriver, MockScript};
    use agos_runtime_host::{HostClock, ManualClock};
    use agos_storage::Storage;
    use std::sync::Arc;

    #[test]
    fn inv_ker_2_register_new_thread_scheduler_failure_rolls_back_directory_and_registry() {
        let storage = Storage::open_in_memory().expect("storage");
        let clock: Arc<dyn HostClock> = Arc::new(ManualClock::new(1_700_000_000_000));
        let ids = Arc::new(DeterministicIdGenerator::new(1_700_000_000_000));
        let driver = Arc::new(MockDriver::new(MockScript::new(Vec::new())));
        let core = Core::new(
            storage,
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            clock,
            ids.clone(),
            crate::ports::RuntimeHostConfig::default(),
        );
        core.start_runtime().expect("runtime");
        core.runtime
            .get()
            .expect("runtime host")
            .scheduler
            .shutdown();
        let bot_id = ids.next_bot_id();
        let thread_id = ids.next_thread_id();
        core.directory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .register_bot(BotRecord::new(bot_id.clone()))
            .expect("register bot");
        let config = ThreadConfig::new(
            bot_id.clone(),
            thread_id.clone(),
            Arc::clone(&core) as Arc<dyn ThreadHost>,
            driver,
        );
        let thread = Thread::new_root(config);
        let meta = ThreadMeta::root(bot_id, thread_id.clone(), 128);
        let error = core
            .register_new_thread(thread, meta, None, false, false)
            .expect_err("scheduler is shut down");
        assert!(matches!(error, KernelError::ShuttingDown), "{error:?}");
        assert!(
            core.thread_meta(&thread_id).is_none(),
            "directory entry must be rolled back"
        );
        assert!(core.registry_get(&thread_id).is_none());
        core.shutdown_components_on_failure();
    }
}
