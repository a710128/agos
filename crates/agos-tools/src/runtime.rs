//! Tool registry, invocation context, policy dispatch, validation, and panic isolation.
//!
//! Spec: docs/architecture/tools.md

use crate::engine::{JobCompletion, JobCreate, ToolEngine, running_tool_execution};
use crate::error;
use crate::idempotency::{
    CachedToolOutcome, HookLedgerRow, HookLedgerSource, IdempotencyRecord, MemoryIdempotencyGuard,
    ToolIdempotencyGuard, canonical_arguments,
};
use crate::schema::validate_arguments;
use agos_domain::{BotId, IdGenerator, JobType, JsonValue, TaskTag, ThreadId, ToolCallId};
use agos_model::CancellationToken;
use agos_thread::{
    HookHost, SpawnError, TaskContext, ThreadHost, ToolCallRequest, ToolError, ToolExecution,
    ToolName, ToolPolicy, ToolSource, ToolSpec, Waitability,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Alias matching the historical waitability name.
pub type ToolWaitability = Waitability;

/// Synchronous legacy tool handler registered in a [`ToolRuntime`].
pub type ToolHandler =
    Arc<dyn Fn(&ToolCallRequest, &TaskContext) -> Result<ToolExecution, ToolError> + Send + Sync>;

/// Read-only view of a thread supplied to tool invocations.
pub trait ToolThreadService: Send + Sync {
    /// Parent thread id according to ownership, if any.
    fn parent_of(&self, thread_id: &ThreadId) -> Option<ThreadId>;
    /// Whether the thread has reached a terminal lifecycle state.
    fn is_terminal(&self, thread_id: &ThreadId) -> bool;
}

/// Optional job-binding capabilities exposed to a tool invocation.
#[derive(Clone)]
pub(crate) struct JobBinding {
    engine: ToolEngine,
    job_id: ToolCallId,
}

impl JobBinding {
    pub(crate) fn new(engine: ToolEngine, job_id: ToolCallId) -> Self {
        Self { engine, job_id }
    }

    pub(crate) fn bind_child_thread(&self, child: ThreadId) -> bool {
        self.engine.bind_job_child_thread(&self.job_id, child)
    }

    pub(crate) fn child_thread_id(&self) -> Option<ThreadId> {
        self.engine
            .job(&self.job_id)
            .and_then(|job| job.child_thread_id)
    }
}

/// Full invocation context passed to [`ToolInvoker`].
#[derive(Clone)]
pub struct ToolCallContext {
    /// Original tool call request.
    pub request: ToolCallRequest,
    /// Owning thread task context snapshot.
    pub task: TaskContext,
    /// Current-registry waitability classification of the tool.
    pub waitability: Waitability,
    /// Job type for backgroundable tools.
    pub job_type: Option<JobType>,
    /// Whether this call runs in background observation mode.
    pub background: bool,
    /// Job id when this call runs through the backgroundable Job path.
    pub job_id: Option<ToolCallId>,
    /// Cooperative cancellation token for this call.
    pub cancellation: CancellationToken,
    /// Optional thread host port.
    pub host: Option<Arc<dyn ThreadHost>>,
    /// Optional extension hook host port.
    pub hook_host: Option<Arc<dyn HookHost>>,
    /// Optional read-only thread service.
    pub thread_service: Option<Arc<dyn ToolThreadService>>,
    /// Identifier generator available to tools.
    pub ids: Arc<dyn IdGenerator>,
    pub(crate) job_binding: Option<JobBinding>,
}

impl fmt::Debug for ToolCallContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolCallContext")
            .field("call_id", &self.request.call_id)
            .field("tool_name", &self.request.tool_name)
            .field("thread_id", &self.task.thread_id)
            .field("attempt", &self.request.attempt)
            .field("waitability", &self.waitability)
            .field("background", &self.background)
            .field("job_id", &self.job_id)
            .finish()
    }
}

impl ToolCallContext {
    /// Owning Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.task.bot_id
    }

    /// Owning Thread identifier.
    pub fn thread_id(&self) -> &ThreadId {
        &self.task.thread_id
    }

    /// Optional opaque task tag.
    pub fn task_tag(&self) -> Option<&TaskTag> {
        self.task.task_tag.as_ref()
    }

    /// Active tool policy.
    pub fn tool_policy(&self) -> &ToolPolicy {
        &self.task.tool_policy
    }

    /// Canonical call identifier.
    pub fn call_id(&self) -> &ToolCallId {
        &self.request.call_id
    }

    /// Attempt number.
    pub fn attempt(&self) -> u32 {
        self.request.attempt
    }

    /// Read-only thread service, when injected.
    pub fn thread_service(&self) -> Option<&Arc<dyn ToolThreadService>> {
        self.thread_service.as_ref()
    }

    /// Attach a child thread to this call's Job record.
    pub fn bind_child_thread(&self, child: ThreadId) -> bool {
        self.job_binding
            .as_ref()
            .is_some_and(|binding| binding.bind_child_thread(child))
    }

    /// Child thread bound to this call's Job, when present.
    pub fn child_thread_id(&self) -> Option<ThreadId> {
        self.job_binding
            .as_ref()
            .and_then(|binding| binding.child_thread_id())
    }

    /// Convenience: generate a fresh thread identifier.
    pub fn next_thread_id(&self) -> ThreadId {
        self.ids.next_thread_id()
    }

    /// Convenience: generate a fresh message identifier.
    pub fn next_message_id(&self) -> agos_domain::MessageId {
        self.ids.next_message_id()
    }
}

/// Synchronous preparation result run before `job.started` is emitted.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ToolPreparation {
    /// Child thread created for a subagent tool.
    pub child_thread_id: Option<ThreadId>,
    /// Optional job type override.
    pub job_type: Option<JobType>,
}

/// Rich tool implementation trait receiving the full invocation context.
///
/// Implementations must not panic; the runtime isolates panics regardless.
pub trait ToolInvoker: Send + Sync {
    /// Explicit Job type capability for waitable tools.
    ///
    /// Waitable tools must declare a Job type either here or through explicit
    /// `register_waitable` registration metadata; names are never interpreted.
    fn job_type(&self) -> Option<JobType> {
        None
    }

    /// Prepare a waitable invocation before Job creation/start event emission.
    fn prepare(&self, _ctx: &ToolCallContext) -> Result<ToolPreparation, ToolError> {
        Ok(ToolPreparation::default())
    }

    /// Invoke the tool.
    fn invoke(&self, ctx: ToolCallContext) -> Result<ToolExecution, ToolError>;
}

struct HandlerInvoker(ToolHandler);

impl ToolInvoker for HandlerInvoker {
    fn invoke(&self, ctx: ToolCallContext) -> Result<ToolExecution, ToolError> {
        (self.0)(&ctx.request, &ctx.task)
    }
}

/// Blocking work executor port used to run Jobs outside model slots.
pub trait ToolExecutor: Send + Sync {
    /// Spawn one blocking task on the shared execution pool.
    fn spawn(&self, work: Box<dyn FnOnce() + Send + 'static>) -> Result<(), SpawnError>;
}

/// Default executor spawning a dedicated detached thread when no host is provided.
#[derive(Debug, Default, Clone, Copy)]
pub struct ThreadExecutor;

impl ToolExecutor for ThreadExecutor {
    fn spawn(&self, work: Box<dyn FnOnce() + Send + 'static>) -> Result<(), SpawnError> {
        std::thread::Builder::new()
            .name("agos-tool-job".to_owned())
            .spawn(work)
            .map(|_| ())
            .map_err(|error| SpawnError::Rejected(error.to_string()))
    }
}

struct HookHostExecutor(Arc<dyn HookHost>);

impl ToolExecutor for HookHostExecutor {
    fn spawn(&self, work: Box<dyn FnOnce() + Send + 'static>) -> Result<(), SpawnError> {
        self.0.spawn_blocking(work)
    }
}

struct ThreadHostExecutor(Arc<dyn ThreadHost>);

impl ToolExecutor for ThreadHostExecutor {
    fn spawn(&self, work: Box<dyn FnOnce() + Send + 'static>) -> Result<(), SpawnError> {
        self.0.spawn_blocking(work);
        Ok(())
    }
}

/// Injected host ports for one dispatch call.
#[derive(Clone, Default)]
pub struct DispatchEnv {
    /// Thread host for wait edges, ids, timestamps, and fire-and-forget spawn.
    pub host: Option<Arc<dyn ThreadHost>>,
    /// Extension hook host for subagent task threads and try-spawn.
    pub hook_host: Option<Arc<dyn HookHost>>,
    /// Explicit executor override.
    pub executor: Option<Arc<dyn ToolExecutor>>,
    /// Optional read-only thread service.
    pub thread_service: Option<Arc<dyn ToolThreadService>>,
}

impl DispatchEnv {
    /// Construct an empty environment.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach a thread host.
    pub fn with_host(mut self, host: Arc<dyn ThreadHost>) -> Self {
        self.host = Some(host);
        self
    }

    /// Attach an extension hook host.
    pub fn with_hook_host(mut self, host: Arc<dyn HookHost>) -> Self {
        self.hook_host = Some(host);
        self
    }

    /// Attach an explicit executor.
    pub fn with_executor(mut self, executor: Arc<dyn ToolExecutor>) -> Self {
        self.executor = Some(executor);
        self
    }

    /// Attach a read-only thread service.
    pub fn with_thread_service(mut self, service: Arc<dyn ToolThreadService>) -> Self {
        self.thread_service = Some(service);
        self
    }

    fn executor(&self) -> Arc<dyn ToolExecutor> {
        if let Some(executor) = &self.executor {
            return Arc::clone(executor);
        }
        if let Some(hook_host) = &self.hook_host {
            return Arc::new(HookHostExecutor(Arc::clone(hook_host)));
        }
        if let Some(host) = &self.host {
            return Arc::new(ThreadHostExecutor(Arc::clone(host)));
        }
        Arc::new(ThreadExecutor)
    }

    fn fresh_message_id(&self, engine: &ToolEngine) -> agos_domain::MessageId {
        if let Some(hook_host) = &self.hook_host {
            return hook_host.ids().next_message_id();
        }
        if let Some(host) = &self.host {
            return host.ids().next_message_id();
        }
        engine.allocate_message_id(None)
    }

    fn sync_now(&self, engine: &ToolEngine) {
        if let Some(hook_host) = &self.hook_host {
            engine.set_now(hook_host.now());
        } else if let Some(host) = &self.host {
            engine.set_now(host.now());
        }
    }
}

/// Per-dispatch options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DispatchOptions {
    /// Request background observation mode for a waitable tool.
    pub background: bool,
}

impl DispatchOptions {
    /// Request background mode.
    pub fn background() -> Self {
        Self { background: true }
    }
}

struct ToolEntry {
    spec: ToolSpec,
    invoker: Arc<dyn ToolInvoker>,
    job_type: Option<JobType>,
}

impl fmt::Debug for ToolEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolEntry")
            .field("spec", &self.spec)
            .field("job_type", &self.job_type)
            .finish()
    }
}

/// Tool registry whose single owner map drives specs, dispatch, and notices.
pub struct ToolRuntime {
    entries: BTreeMap<ToolName, ToolEntry>,
    order: Vec<ToolName>,
    diagnostics: Vec<String>,
    engine: ToolEngine,
    guard: Arc<dyn ToolIdempotencyGuard>,
    ledger: Option<Arc<dyn HookLedgerSource>>,
    ids: Arc<dyn IdGenerator>,
    dispatch_env: DispatchEnv,
}

impl fmt::Debug for ToolRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolRuntime")
            .field("tools", &self.entries.len())
            .field("diagnostics", &self.diagnostics)
            .finish()
    }
}

impl Default for ToolRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolRuntime {
    /// Construct an empty registry with an in-memory idempotency guard.
    pub fn new() -> Self {
        Self::with_ports(Arc::new(MemoryIdempotencyGuard::new()), None)
    }

    /// Construct an empty registry with an injected idempotency guard.
    pub fn with_guard(guard: Arc<dyn ToolIdempotencyGuard>) -> Self {
        Self::with_ports(guard, None)
    }

    /// Construct an empty registry with injected guard and read-only ledger ports.
    pub fn with_ports(
        guard: Arc<dyn ToolIdempotencyGuard>,
        ledger: Option<Arc<dyn HookLedgerSource>>,
    ) -> Self {
        let ids: Arc<dyn IdGenerator> = Arc::new(agos_domain::DeterministicIdGenerator::new(0));
        Self {
            entries: BTreeMap::new(),
            order: Vec::new(),
            diagnostics: Vec::new(),
            engine: ToolEngine::with_ids(Arc::clone(&ids)),
            guard,
            ledger,
            ids,
            dispatch_env: DispatchEnv::default(),
        }
    }

    /// Attach the default host ports/executor used by `ToolSource::start`.
    pub fn with_dispatch_env(mut self, env: DispatchEnv) -> Self {
        self.dispatch_env = env;
        self
    }

    /// Replace the default dispatch environment.
    pub fn set_dispatch_env(&mut self, env: DispatchEnv) {
        self.dispatch_env = env;
    }

    /// Current default dispatch environment.
    pub fn dispatch_env(&self) -> &DispatchEnv {
        &self.dispatch_env
    }

    /// Shared engine handle for Job/wait/subagent operations.
    pub fn engine(&self) -> ToolEngine {
        self.engine.clone()
    }

    /// Inject/update the fallback id generator.
    pub fn set_id_generator(&mut self, ids: Arc<dyn IdGenerator>) {
        self.ids = Arc::clone(&ids);
        self.engine.set_id_generator(ids);
    }

    /// Inject the current timestamp for synthetic notifications.
    pub fn set_now(&self, now: agos_domain::Timestamp) {
        self.engine.set_now(now);
    }

    /// Update the engine's bounded retention bounds and prune eligible records.
    pub fn set_retention(
        &self,
        policy: crate::job_types::RetentionPolicy,
    ) -> crate::job_types::RetentionReport {
        self.engine.set_retention(policy)
    }

    /// Install an ordered engine emission sink.
    pub fn set_sink(&self, sink: Arc<dyn crate::engine::ToolEngineSink>) {
        self.engine.set_sink(sink);
    }

    /// Register one legacy `ToolHandler`; duplicate names keep the first owner.
    pub fn register(&mut self, spec: ToolSpec, handler: ToolHandler) -> bool {
        self.insert_entry(spec, Arc::new(HandlerInvoker(handler)), None)
    }

    /// Register one rich [`ToolInvoker`]; duplicate names keep the first owner.
    ///
    /// Waitable invokers must declare a Job type through
    /// [`ToolInvoker::job_type`] or use [`Self::register_waitable`].
    pub fn register_invoker(&mut self, spec: ToolSpec, invoker: Arc<dyn ToolInvoker>) -> bool {
        let job_type = invoker.job_type();
        self.insert_entry(spec, invoker, job_type)
    }

    /// Register one waitable tool with an explicit Job type.
    pub fn register_waitable(
        &mut self,
        spec: ToolSpec,
        invoker: Arc<dyn ToolInvoker>,
        job_type: JobType,
    ) -> bool {
        if spec.waitability != Waitability::Waitable {
            self.diagnostics.push(format!(
                "tool {:?} is not waitable and cannot be registered with a Job type",
                spec.name.as_str()
            ));
            return false;
        }
        self.insert_entry(spec, invoker, Some(job_type))
    }

    fn insert_entry(
        &mut self,
        spec: ToolSpec,
        invoker: Arc<dyn ToolInvoker>,
        job_type: Option<JobType>,
    ) -> bool {
        if self.entries.contains_key(&spec.name) {
            self.diagnostics.push(format!(
                "duplicate tool name {:?} ignored; first owner kept",
                spec.name.as_str()
            ));
            return false;
        }
        let job_type = if spec.waitability == Waitability::Waitable {
            match job_type {
                Some(job_type) => Some(job_type),
                None => {
                    self.diagnostics.push(format!(
                        "waitable tool {:?} requires an explicit Job type declaration",
                        spec.name.as_str()
                    ));
                    return false;
                }
            }
        } else {
            None
        };
        self.order.push(spec.name.clone());
        self.entries.insert(
            spec.name.clone(),
            ToolEntry {
                spec,
                invoker,
                job_type,
            },
        );
        true
    }

    /// Registration diagnostics such as duplicate owner conflicts.
    pub fn diagnostics(&self) -> &[String] {
        &self.diagnostics
    }

    /// Number of owned tools.
    pub fn tool_count(&self) -> usize {
        self.entries.len()
    }

    /// Whether a tool name has an owner.
    pub fn contains(&self, name: &ToolName) -> bool {
        self.entries.contains_key(name)
    }

    /// All registered tool names sorted lexicographically.
    pub fn available_tool_names(&self) -> BTreeSet<String> {
        self.entries
            .keys()
            .map(|name| name.as_str().to_owned())
            .collect()
    }

    /// Look up one registered spec.
    pub fn spec(&self, name: &ToolName) -> Option<&ToolSpec> {
        self.entries.get(name).map(|entry| &entry.spec)
    }

    /// Current-registry waitability classification, never persisted.
    pub fn waitability(&self, name: &ToolName) -> Option<Waitability> {
        self.spec(name).map(|spec| spec.waitability)
    }

    /// Update one tool's current-registry waitability in place.
    ///
    /// Existing Jobs are untouched; only subsequent requests use the new value.
    pub fn update_waitability(&mut self, name: &ToolName, waitability: Waitability) -> bool {
        match self.entries.get_mut(name) {
            Some(entry) => {
                entry.spec.waitability = waitability;
                true
            }
            None => false,
        }
    }

    /// Registered specs in registration order, filtered by `ctx.tool_policy`.
    pub fn filtered_specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.order
            .iter()
            .filter_map(|name| self.entries.get(name))
            .filter(|entry| ctx.tool_policy.allows(&entry.spec.name))
            .map(|entry| entry.spec.clone())
            .collect()
    }

    fn allowed_entry(&self, name: &ToolName, policy: &ToolPolicy) -> Option<&ToolEntry> {
        if !policy.allows(name) {
            return None;
        }
        self.entries.get(name)
    }

    /// Read opaque ledger rows through the injected read-only port.
    pub fn load_ledger_rows(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        extension: &str,
    ) -> Result<Vec<HookLedgerRow>, ToolError> {
        match &self.ledger {
            Some(ledger) => ledger.load_rows(bot_id, thread_id, extension),
            None => Ok(Vec::new()),
        }
    }

    fn check_idempotency(
        &self,
        call: &ToolCallRequest,
        ctx: &TaskContext,
    ) -> Result<Option<Result<ToolExecution, ToolError>>, ToolError> {
        if call.idempotency_key.is_empty() {
            return Ok(None);
        }
        let Some(record) = self.guard.lookup(&ctx.bot_id, &call.idempotency_key)? else {
            return Ok(None);
        };
        let canonical = canonical_arguments(&call.input);
        if record.tool_name != call.tool_name.as_str() || record.canonical_arguments != canonical {
            return Err(ToolError::new(format!(
                "idempotency key {:?} was reused with different tool or parameters",
                call.idempotency_key
            ))
            .with_code(error::IDEMPOTENCY_CONFLICT));
        }
        Ok(Some(match record.outcome {
            CachedToolOutcome::Completed(execution) => Ok(execution),
            CachedToolOutcome::Failed(error) => Err(error),
        }))
    }

    fn store_idempotency(
        &self,
        call: &ToolCallRequest,
        ctx: &TaskContext,
        outcome: &Result<ToolExecution, ToolError>,
    ) -> Result<(), ToolError> {
        if call.idempotency_key.is_empty() {
            return Ok(());
        }
        let cached = match outcome {
            Ok(execution) => CachedToolOutcome::Completed(execution.clone()),
            Err(error_value) => CachedToolOutcome::Failed(error_value.clone()),
        };
        let record = IdempotencyRecord::new(call.tool_name.as_str(), &call.input, cached);
        self.guard
            .record(&ctx.bot_id, &call.idempotency_key, record)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_context(
        &self,
        call: &ToolCallRequest,
        task: &TaskContext,
        waitability: Waitability,
        job_type: Option<JobType>,
        background: bool,
        job_id: Option<ToolCallId>,
        child_thread_id: Option<ThreadId>,
        cancellation: CancellationToken,
        env: &DispatchEnv,
    ) -> ToolCallContext {
        let job_binding = job_id
            .as_ref()
            .map(|job_id| JobBinding::new(self.engine.clone(), job_id.clone()));
        let context = ToolCallContext {
            request: call.clone(),
            task: task.clone(),
            waitability,
            job_type,
            background,
            job_id,
            cancellation,
            host: env.host.clone(),
            hook_host: env.hook_host.clone(),
            thread_service: env.thread_service.clone(),
            ids: Arc::clone(&self.ids),
            job_binding,
        };
        // Expose prepared child through the binding when present.
        if let Some(child) = child_thread_id {
            context.bind_child_thread(child);
        }
        context
    }

    /// Full dispatch with host ports, policy filtering, validation, idempotency,
    /// panic isolation, and Job semantics.
    pub fn dispatch(
        &self,
        call: ToolCallRequest,
        task: &TaskContext,
        env: &DispatchEnv,
        options: DispatchOptions,
    ) -> Result<ToolExecution, ToolError> {
        if !task.tool_policy.allows(&call.tool_name) {
            return Err(
                ToolError::new(format!("tool {} is not allowed", call.tool_name))
                    .with_code(error::TOOL_NOT_ALLOWED),
            );
        }
        let Some(entry) = self.allowed_entry(&call.tool_name, &task.tool_policy) else {
            return Err(ToolError::new(format!("unknown tool {}", call.tool_name))
                .with_code(error::UNKNOWN_TOOL));
        };
        validate_arguments(&entry.spec.parameters, &call.input)?;
        let input_background = match &call.input {
            JsonValue::Object(map) => {
                matches!(map.get("background"), Some(JsonValue::Bool(true)))
            }
            _ => false,
        };
        let requested_background = options.background || input_background;
        if requested_background && entry.spec.waitability != Waitability::Waitable {
            return Err(ToolError::new(format!(
                "tool {} does not support background execution",
                call.tool_name
            ))
            .with_code(error::NOT_BACKGROUNDABLE));
        }
        if let Some(cached) = self.check_idempotency(&call, task)? {
            return cached;
        }
        env.sync_now(&self.engine);
        if entry.spec.waitability == Waitability::Waitable {
            return self.dispatch_job(call, task, env, entry, requested_background);
        }
        let context = self.build_context(
            &call,
            task,
            entry.spec.waitability,
            None,
            false,
            None,
            None,
            CancellationToken::new(),
            env,
        );
        let result = panic_isolated_invoke(Arc::clone(&entry.invoker), context, &call.tool_name);
        self.store_idempotency(&call, task, &result)?;
        result
    }

    fn dispatch_job(
        &self,
        call: ToolCallRequest,
        task: &TaskContext,
        env: &DispatchEnv,
        entry: &ToolEntry,
        background: bool,
    ) -> Result<ToolExecution, ToolError> {
        let job_id = call.call_id.clone();
        let provisional = self.build_context(
            &call,
            task,
            entry.spec.waitability,
            entry.job_type,
            background,
            Some(job_id.clone()),
            None,
            CancellationToken::new(),
            env,
        );
        let preparation = match panic_isolated_prepare(Arc::clone(&entry.invoker), &provisional) {
            Ok(preparation) => preparation,
            Err(error_value) => {
                self.store_idempotency(&call, task, &Err(error_value.clone()))?;
                return Err(error_value);
            }
        };
        let Some(job_type) = preparation.job_type.or(entry.job_type) else {
            let error_value = ToolError::new(format!(
                "waitable tool {} has no explicit Job type",
                call.tool_name
            ))
            .with_code(error::JOB_TYPE_MISSING);
            self.store_idempotency(&call, task, &Err(error_value.clone()))?;
            return Err(error_value);
        };
        let notification_id = background.then(|| env.fresh_message_id(&self.engine));
        let created = self.engine.create_job(JobCreate {
            job_id: job_id.clone(),
            call_id: call.call_id.clone(),
            bot_id: task.bot_id.clone(),
            thread_id: task.thread_id.clone(),
            turn_id: call.turn_id.clone(),
            reply_message_id: call.reply_message_id.clone(),
            tool_name: call.tool_name.as_str().to_owned(),
            job_type,
            input: call.input.clone(),
            background,
            child_thread_id: preparation.child_thread_id.clone(),
            notification_id,
        });
        if let Err(error_value) = created {
            self.store_idempotency(&call, task, &Err(error_value.clone()))?;
            return Err(error_value);
        }
        let cancellation = self.engine.cancellation_token(&job_id).unwrap_or_default();
        let context = self.build_context(
            &call,
            task,
            entry.spec.waitability,
            Some(job_type),
            background,
            Some(job_id.clone()),
            preparation.child_thread_id,
            cancellation,
            env,
        );
        let invoker = Arc::clone(&entry.invoker);
        let engine = self.engine.clone();
        let name = call.tool_name.clone();
        let worker_job_id = job_id.clone();
        let executor = env.executor();
        let spawn = executor.spawn(Box::new(move || {
            let outcome = panic_isolated_invoke(invoker, context, &name);
            let completion = match outcome {
                Ok(execution) => JobCompletion::Completed(execution),
                Err(error_value) => JobCompletion::Failed(error_value),
            };
            engine.complete_job(&worker_job_id, completion);
        }));
        if let Err(spawn_error) = spawn {
            self.engine
                .cancel_job(&job_id, "failed to spawn background job");
            let error_value =
                ToolError::new(format!("failed to spawn job {job_id}: {spawn_error}"))
                    .with_code(error::SPAWN_FAILED);
            self.store_idempotency(&call, task, &Err(error_value.clone()))?;
            return Err(error_value);
        }
        if background {
            let execution = running_tool_execution(&job_id);
            self.store_idempotency(&call, task, &Ok(execution.clone()))?;
            return Ok(execution);
        }
        let result = match self.engine.wait_foreground(&job_id) {
            crate::engine::ForegroundOutcome::Completed(execution) => Ok(execution),
            crate::engine::ForegroundOutcome::Failed(error_value) => Err(error_value),
            crate::engine::ForegroundOutcome::Running => Ok(running_tool_execution(&job_id)),
        };
        self.store_idempotency(&call, task, &result)?;
        result
    }

    /// Convert blocking foreground Jobs of a thread to background observation.
    pub fn background_thread(&self, thread_id: &ThreadId) -> crate::engine::BackgroundOutcome {
        self.engine.background_thread(thread_id)
    }

    /// Wait for one own Job.
    pub fn wait_job(
        &self,
        owner_thread: &ThreadId,
        wait_call: &ToolCallId,
        job_id: &ToolCallId,
        timeout_ms: Option<u64>,
    ) -> Result<crate::engine::WaitResult, ToolError> {
        self.engine
            .wait_job(owner_thread, wait_call, job_id, timeout_ms, None)
    }

    /// Wait for one own subagent child.
    pub fn wait_child(
        &self,
        owner_thread: &ThreadId,
        wait_call: &ToolCallId,
        child_thread_id: &ThreadId,
        timeout_ms: Option<u64>,
        host: Option<&dyn ThreadHost>,
    ) -> Result<crate::engine::WaitResult, ToolError> {
        self.engine.wait_child(
            owner_thread,
            wait_call,
            child_thread_id,
            timeout_ms,
            host,
            None,
        )
    }
}

fn panic_isolated_prepare(
    invoker: Arc<dyn ToolInvoker>,
    ctx: &ToolCallContext,
) -> Result<ToolPreparation, ToolError> {
    match catch_unwind(AssertUnwindSafe(|| invoker.prepare(ctx))) {
        Ok(result) => result,
        Err(_) => Err(ToolError::new(format!(
            "tool {} panicked during prepare",
            ctx.request.tool_name
        ))
        .with_code(error::TOOL_PANIC)),
    }
}

fn panic_isolated_invoke(
    invoker: Arc<dyn ToolInvoker>,
    ctx: ToolCallContext,
    tool_name: &ToolName,
) -> Result<ToolExecution, ToolError> {
    match catch_unwind(AssertUnwindSafe(|| invoker.invoke(ctx))) {
        Ok(result) => result,
        Err(_) => {
            Err(ToolError::new(format!("tool {tool_name} panicked")).with_code(error::TOOL_PANIC))
        }
    }
}

impl ToolSource for ToolRuntime {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.filtered_specs(ctx)
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        self.dispatch(call, ctx, &self.dispatch_env, DispatchOptions::default())
    }
}
