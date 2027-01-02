//! Product composition root: two-phase kernel/tools/memory assembly.
//!
//! Spec: docs/architecture/kernel.md (INV-KER-2, INV-KER-3)

use crate::adapters::{
    DeferredThreadService, StorageHookLedger, StorageIdempotencyGuard, ToolKernelSink,
};
use crate::config::{ModelEndpointConfig, ModelKind, PluginsSettings, ServerConfig};
use agos_bot::{MemoryPluginFactory, MemorySubsystem};
use agos_domain::{BotPluginRegistration, DeterministicIdGenerator, IdGenerator, JsonValue};
use agos_kernel::{Kernel, KernelPorts, RuntimeHostConfig};
use agos_model::{MockDriver, MockScript, ModelDriver};
use agos_model_rig::{ModelRigConfig, RigProvider, build_rig_driver};
use agos_plugin::{PluginFactory, PluginRegistry};
use agos_runtime_host::{HostClock, SystemClock};
use agos_scheduler::{ModelPoolSpec, SchedulerConfig};
use agos_storage::{Storage, StorageHandle, StorageOptions};
use agos_thread::HistorySource;
use agos_tools::{
    DispatchEnv, RetentionPolicy, ToolRuntime, ToolsPluginFactory, register_subagent_tool,
    register_wait_tool,
};
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Composition/server construction error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerError {
    /// Configuration error.
    Config(String),
    /// Filesystem error.
    Io(String),
    /// Storage open/read error.
    Storage(String),
    /// Kernel assembly error.
    Kernel(String),
    /// Memory subsystem construction error.
    Memory(String),
    /// Model driver construction error.
    Model(String),
    /// Server socket/lifecycle error.
    Server(String),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(message) => write!(f, "config error: {message}"),
            Self::Io(message) => write!(f, "io error: {message}"),
            Self::Storage(message) => write!(f, "storage error: {message}"),
            Self::Kernel(message) => write!(f, "kernel error: {message}"),
            Self::Memory(message) => write!(f, "memory error: {message}"),
            Self::Model(message) => write!(f, "model error: {message}"),
            Self::Server(message) => write!(f, "server error: {message}"),
        }
    }
}

impl std::error::Error for ServerError {}

/// Assembled product components before socket binding.
pub struct Composition {
    /// Effective configuration.
    pub config: ServerConfig,
    /// Assembled kernel facade.
    pub kernel: Arc<Kernel>,
    /// Tools extension bundle.
    pub tools: Arc<ToolRuntime>,
    /// Optional memory extension bundle.
    pub memory: Option<Arc<MemorySubsystem>>,
    /// Shared storage handle for read-only adapters.
    pub storage: StorageHandle,
    /// Injected clock.
    pub clock: Arc<dyn HostClock>,
}

/// Deferred tool registration callback used before default built-ins.
type ConfigureTools = Box<dyn FnOnce(&mut ToolRuntime) + Send>;

/// Builder that allows tests to inject deterministic drivers/tools/clock.
pub struct ServerBuilder {
    pub(crate) config: ServerConfig,
    main_driver: Option<Arc<dyn ModelDriver>>,
    background_driver: Option<Arc<dyn ModelDriver>>,
    clock: Option<Arc<dyn HostClock>>,
    ids: Option<Arc<dyn IdGenerator>>,
    configure_tools: Option<ConfigureTools>,
}

impl ServerBuilder {
    /// Start from a validated server configuration.
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config,
            main_driver: None,
            background_driver: None,
            clock: None,
            ids: None,
            configure_tools: None,
        }
    }

    /// Replace the main driver constructed from config.
    pub fn main_driver(mut self, driver: Arc<dyn ModelDriver>) -> Self {
        self.main_driver = Some(driver);
        self
    }

    /// Replace the background driver constructed from config.
    pub fn background_driver(mut self, driver: Arc<dyn ModelDriver>) -> Self {
        self.background_driver = Some(driver);
        self
    }

    /// Inject a deterministic/manual clock.
    pub fn clock(mut self, clock: Arc<dyn HostClock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Inject a deterministic ID generator.
    pub fn ids(mut self, ids: Arc<dyn IdGenerator>) -> Self {
        self.ids = Some(ids);
        self
    }

    /// Configure extra tools before default built-ins are registered.
    pub fn configure_tools(
        mut self,
        configure: impl FnOnce(&mut ToolRuntime) + Send + 'static,
    ) -> Self {
        self.configure_tools = Some(Box::new(configure));
        self
    }

    /// Execute the two-phase kernel/tools/memory assembly.
    pub fn build(self) -> Result<Composition, ServerError> {
        ensure_home_layout(&self.config.home)?;
        let storage =
            Storage::open_with_options(self.config.database_path(), StorageOptions::default())
                .map_err(|error| ServerError::Storage(error.to_string()))?;
        let storage_handle = storage.handle();

        let main_driver = match self.main_driver {
            Some(driver) => driver,
            None => build_driver_from_endpoint(&self.config.models.main, "main")?,
        };
        let background_driver = match self.background_driver {
            Some(driver) => Some(driver),
            None => match &self.config.models.background {
                Some(endpoint) => Some(build_driver_from_endpoint(endpoint, "background")?),
                None => None,
            },
        };
        let clock: Arc<dyn HostClock> = self
            .clock
            .unwrap_or_else(|| Arc::new(SystemClock) as Arc<dyn HostClock>);
        let ids: Arc<dyn IdGenerator> = self.ids.unwrap_or_else(default_ids);
        let runtime_config = RuntimeHostConfig {
            scheduler: SchedulerConfig {
                global_slots: self.config.scheduler.max_concurrent_requests,
                pools: self
                    .config
                    .scheduler
                    .pools
                    .iter()
                    .map(|pool| ModelPoolSpec::new(&pool.driver, &pool.model, pool.limit))
                    .collect(),
                max_queued_turns: self.config.scheduler.max_queued_turns,
            },
            pool_workers: self.config.scheduler.pool_workers,
            pool_queue_capacity: self.config.scheduler.pool_queue_capacity,
            max_model_retries: self.config.scheduler.retry_max_attempts,
        };

        let clock_for_server = Arc::clone(&clock);
        let ports = KernelPorts::new(
            storage,
            main_driver,
            clock,
            Arc::clone(&ids),
            runtime_config,
        )
        .with_plugin_data_root(self.config.home.clone())
        .with_background_driver(background_driver)
        .map_err(|error| ServerError::Kernel(error.to_string()))?;
        let hook_host = ports.hook_host();
        let thread_host = ports.thread_host();
        let history: Arc<dyn HistorySource> = Arc::new(ports.history_port());

        let guard = Arc::new(StorageIdempotencyGuard::new(storage_handle.clone()));
        let ledger = Arc::new(StorageHookLedger::new(storage_handle.clone()));
        let mut runtime = ToolRuntime::with_ports(guard, Some(ledger));
        runtime.set_id_generator(Arc::clone(&ids));
        runtime.set_now(ports.now());
        runtime.set_retention(RetentionPolicy::new(
            self.config.tools.max_terminal_jobs,
            self.config.tools.max_notifications,
            self.config.tools.max_terminal_subagents,
        ));
        let deferred_thread_service = DeferredThreadService::new();
        let dispatch_env = DispatchEnv::new()
            .with_host(thread_host)
            .with_hook_host(Arc::clone(&hook_host))
            .with_thread_service(
                Arc::clone(&deferred_thread_service) as Arc<dyn agos_tools::ToolThreadService>
            );
        runtime.set_dispatch_env(dispatch_env);
        if let Some(configure) = self.configure_tools {
            configure(&mut runtime);
        }
        let _ = register_wait_tool(&mut runtime);
        let _ = register_subagent_tool(&mut runtime);
        let engine = runtime.engine();
        runtime.set_sink(Arc::new(ToolKernelSink::new(
            Arc::clone(&hook_host),
            engine,
        )));
        let tools = Arc::new(runtime);

        let memory = if self.config.memory.enabled {
            let subsystem = MemorySubsystem::new(
                self.config.memory.config.clone(),
                self.config.home.clone(),
                hook_host,
                history,
            )
            .map_err(|error| ServerError::Memory(error.to_string()))?;
            Some(Arc::new(subsystem))
        } else {
            None
        };

        // Composition-root canonical order: tools factory first, memory second.
        let mut factories: Vec<Arc<dyn PluginFactory>> =
            vec![ToolsPluginFactory::shared(Arc::clone(&tools))];
        if let Some(memory) = &memory {
            factories.push(MemoryPluginFactory::shared(Arc::clone(memory)));
        }
        let defaults = default_plugin_registrations(&factories, &self.config.plugins)?;
        let ports = ports.with_default_plugins(defaults);
        let registry = PluginRegistry::try_from_factories(factories)
            .map_err(|error| ServerError::Kernel(error.to_string()))?;
        let kernel = Arc::new(
            Kernel::assemble(ports, registry)
                .map_err(|error| ServerError::Kernel(error.to_string()))?,
        );
        deferred_thread_service.bind(&kernel);
        Ok(Composition {
            config: self.config,
            kernel,
            tools,
            memory,
            storage: storage_handle,
            clock: clock_for_server,
        })
    }
}

fn default_plugin_registrations(
    factories: &[Arc<dyn PluginFactory>],
    settings: &PluginsSettings,
) -> Result<Vec<BotPluginRegistration>, ServerError> {
    let mut registrations = Vec::with_capacity(factories.len());
    let mut known = BTreeSet::new();
    for factory in factories {
        let manifest = factory.manifest();
        known.insert(manifest.id.as_str().to_owned());
    }
    for configured in settings.defaults.keys() {
        if !known.contains(configured) {
            return Err(ServerError::Config(format!(
                "plugins.defaults references unknown compiled plugin factory {configured}"
            )));
        }
    }
    for factory in factories {
        let manifest = factory.manifest();
        let config = if settings.defaults.is_empty() {
            JsonValue::Object(Default::default())
        } else {
            let Some(config) = settings.defaults.get(manifest.id.as_str()) else {
                continue;
            };
            config.clone()
        };
        factory
            .validate_config(&config)
            .map_err(|error| ServerError::Config(format!("plugin {}: {error}", manifest.id)))?;
        registrations.push(BotPluginRegistration::new(
            manifest.id.clone(),
            manifest.version,
            config,
        ));
    }
    Ok(registrations)
}

fn default_ids() -> Arc<dyn IdGenerator> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let seed = nanos ^ ((std::process::id() as u64) << 32);
    Arc::new(DeterministicIdGenerator::new(seed))
}

fn ensure_dir_private(path: &Path) -> Result<(), ServerError> {
    std::fs::create_dir_all(path)
        .map_err(|error| ServerError::Io(format!("create {}: {error}", path.display())))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| ServerError::Io(format!("chmod {}: {error}", path.display())))?;
    }
    Ok(())
}

/// Create the private product home layout with 0700 directories.
pub fn ensure_home_layout(home: &Path) -> Result<(), ServerError> {
    ensure_dir_private(home)?;
    ensure_dir_private(&home.join("data"))?;
    ensure_dir_private(&home.join("run"))?;
    ensure_dir_private(&home.join("bots"))?;
    Ok(())
}

fn build_driver_from_endpoint(
    endpoint: &ModelEndpointConfig,
    role: &str,
) -> Result<Arc<dyn ModelDriver>, ServerError> {
    match endpoint.kind {
        ModelKind::Mock => {
            let script = match &endpoint.script_file {
                Some(path) => {
                    let text = std::fs::read_to_string(path).map_err(|error| {
                        ServerError::Model(format!(
                            "{role} mock script {}: {error}",
                            path.display()
                        ))
                    })?;
                    MockScript::from_json_str(&text).map_err(|error| {
                        ServerError::Model(format!(
                            "{role} mock script {} invalid: {error}",
                            path.display()
                        ))
                    })?
                }
                None => MockScript::new(Vec::new()),
            };
            Ok(Arc::new(MockDriver::new(script)))
        }
        ModelKind::Rig => {
            let provider_name = endpoint.provider.as_str();
            let provider = RigProvider::parse(provider_name).ok_or_else(|| {
                ServerError::Model(format!("{role}: unknown rig provider {provider_name:?}"))
            })?;
            let api_key = if let Some(env_name) = &endpoint.api_key_env {
                std::env::var(env_name).map_err(|_| {
                    ServerError::Model(format!("{role}: api_key_env {env_name:?} is not set"))
                })?
            } else if let Some(path) = &endpoint.api_key_file {
                std::fs::read_to_string(path)
                    .map_err(|error| {
                        ServerError::Model(format!(
                            "{role}: failed to read api_key_file {}: {error}",
                            path.display()
                        ))
                    })?
                    .trim()
                    .to_owned()
            } else {
                return Err(ServerError::Model(format!(
                    "{role}: rig model requires api_key_env or api_key_file"
                )));
            };
            if api_key.trim().is_empty() {
                return Err(ServerError::Model(format!(
                    "{role}: rig api key must not be empty"
                )));
            }
            let model = endpoint
                .model
                .clone()
                .filter(|model| !model.trim().is_empty())
                .ok_or_else(|| ServerError::Model(format!("{role}: rig model is missing")))?;
            let mut rig = ModelRigConfig::new(provider, model, api_key);
            if let Some(base_url) = &endpoint.base_url {
                rig = rig.with_base_url(base_url.clone());
            }
            if let Some(timeout_ms) = endpoint.timeout_ms {
                rig = rig.with_timeout(Duration::from_millis(timeout_ms));
            }
            rig = rig.with_stream(endpoint.stream);
            build_rig_driver(rig).map_err(|error| ServerError::Model(format!("{role}: {error}")))
        }
    }
}
