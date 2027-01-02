//! Strict `config.toml` parsing, validation, defaults, and redacted model settings.
//!
//! Spec: docs/architecture/protocol.md

use agos_bot::memory::config::MemoryConfig;
use agos_domain::JsonValue;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

/// Configuration validation/read error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    /// Construct a configuration error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Human-readable error text.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Model driver kind selected in config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelKind {
    /// Deterministic scripted Mock driver.
    Mock,
    /// Real rig-core adapter driver.
    Rig,
}

/// One model endpoint configuration (main or optional background).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelEndpointConfig {
    /// Driver kind.
    pub kind: ModelKind,
    /// Optional JSON script file for Mock drivers.
    pub script_file: Option<PathBuf>,
    /// Provider family name for rig drivers.
    pub provider: String,
    /// Provider model identifier.
    pub model: Option<String>,
    /// Environment variable holding the API key.
    pub api_key_env: Option<String>,
    /// File holding the API key.
    pub api_key_file: Option<PathBuf>,
    /// Optional provider base URL override.
    pub base_url: Option<String>,
    /// Optional overall request timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Whether rig requests use streaming mode.
    pub stream: bool,
}

impl Default for ModelEndpointConfig {
    fn default() -> Self {
        Self {
            kind: ModelKind::Mock,
            script_file: None,
            provider: "openai_compatible".to_owned(),
            model: None,
            api_key_env: None,
            api_key_file: None,
            base_url: None,
            timeout_ms: None,
            stream: true,
        }
    }
}

/// Main and optional background model configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelsConfig {
    /// Main model endpoint; defaults to Mock.
    pub main: ModelEndpointConfig,
    /// Optional background/internal model endpoint; `None` reuses main.
    pub background: Option<ModelEndpointConfig>,
}

/// Unix socket path and permission configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocketConfig {
    /// Explicit socket path; defaults to `<home>/run/agos.sock`.
    pub path: Option<PathBuf>,
    /// Socket file permission bits (default `0o600`).
    pub mode: u32,
}

impl Default for SocketConfig {
    fn default() -> Self {
        Self {
            path: None,
            mode: 0o600,
        }
    }
}

/// Ordered model pool rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolConfig {
    /// Driver whole-string pattern with optional `*`.
    pub driver: String,
    /// Model whole-string pattern with optional `*`.
    pub model: String,
    /// Concurrency limit; `0` means unlimited.
    pub limit: usize,
}

/// Scheduler and runtime host configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerSettings {
    /// Global concurrent model request limit; `0` means unlimited.
    pub max_concurrent_requests: usize,
    /// Ordered model pool rules.
    pub pools: Vec<PoolConfig>,
    /// Maximum Ready + QueuedForSlot turns.
    pub max_queued_turns: usize,
    /// Retryable model error retry limit per turn.
    pub retry_max_attempts: u32,
    /// Execution pool worker count.
    pub pool_workers: usize,
    /// Optional bounded execution pool queue capacity.
    pub pool_queue_capacity: Option<usize>,
}

impl Default for SchedulerSettings {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 0,
            pools: Vec::new(),
            max_queued_turns: 1024,
            retry_max_attempts: 3,
            pool_workers: 4,
            pool_queue_capacity: None,
        }
    }
}

/// Tools retention settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolsSettings {
    /// Maximum retained terminal Job records.
    pub max_terminal_jobs: usize,
    /// Maximum retained resolved notification records.
    pub max_notifications: usize,
    /// Maximum retained terminal subagent child records.
    pub max_terminal_subagents: usize,
}

impl Default for ToolsSettings {
    fn default() -> Self {
        Self {
            max_terminal_jobs: 1024,
            max_notifications: 1024,
            max_terminal_subagents: 1024,
        }
    }
}

/// Memory subsystem settings: enablement flag plus `MemoryConfig` values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySettings {
    /// Whether the real memory subsystem is constructed.
    pub enabled: bool,
    /// Validated memory configuration passed to `agos-bot`.
    pub config: MemoryConfig,
}

impl Default for MemorySettings {
    fn default() -> Self {
        Self {
            enabled: true,
            config: MemoryConfig::default(),
        }
    }
}

/// Plugin defaults configured from `[plugins]`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PluginsSettings {
    /// Ordered per-factory default config keyed by compiled factory id. Empty
    /// means "register every compiled built-in factory with empty config".
    pub defaults: BTreeMap<String, JsonValue>,
}

/// Server transport/scheduling limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeSettings {
    /// Per-connection outbound queue capacity (slow subscriber isolation).
    pub outbound_queue_capacity: usize,
    /// Optional concurrent connection limit; `None` means unlimited.
    pub max_connections: Option<usize>,
    /// Graceful shutdown join timeout in milliseconds.
    pub shutdown_timeout_ms: u64,
}

impl Default for RuntimeSettings {
    fn default() -> Self {
        Self {
            outbound_queue_capacity: 64,
            max_connections: None,
            shutdown_timeout_ms: 5_000,
        }
    }
}

/// Fully validated server configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerConfig {
    /// Product home directory.
    pub home: PathBuf,
    /// Unix socket configuration.
    pub socket: SocketConfig,
    /// Main and background model configuration.
    pub models: ModelsConfig,
    /// Scheduler/runtime host settings.
    pub scheduler: SchedulerSettings,
    /// Tools retention settings.
    pub tools: ToolsSettings,
    /// Memory subsystem settings.
    pub memory: MemorySettings,
    /// Plugin default config template/settings.
    pub plugins: PluginsSettings,
    /// Server transport settings.
    pub server: RuntimeSettings,
}

impl ServerConfig {
    /// Construct default configuration rooted at `home`.
    pub fn for_home(home: impl Into<PathBuf>) -> Self {
        Self {
            home: home.into(),
            socket: SocketConfig::default(),
            models: ModelsConfig::default(),
            scheduler: SchedulerSettings::default(),
            tools: ToolsSettings::default(),
            memory: MemorySettings::default(),
            plugins: PluginsSettings::default(),
            server: RuntimeSettings::default(),
        }
    }

    /// Effective socket path.
    pub fn socket_path(&self) -> PathBuf {
        self.socket
            .path
            .clone()
            .unwrap_or_else(|| self.home.join("run").join("agos.sock"))
    }

    /// Database path.
    pub fn database_path(&self) -> PathBuf {
        self.home.join("data").join("agos.db")
    }

    /// Run directory path.
    pub fn run_dir(&self) -> PathBuf {
        self.home.join("run")
    }

    /// Read and strictly validate a `config.toml` file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|error| {
            ConfigError::new(format!("failed to read config {}: {error}", path.display()))
        })?;
        Self::from_toml_str(&text)
    }

    /// Parse and strictly validate configuration TOML text.
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let raw: RawConfig = toml::from_str(text)
            .map_err(|error| ConfigError::new(format!("invalid config: {error}")))?;
        raw.into_config()
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    home: String,
    #[serde(default)]
    socket: RawSocket,
    #[serde(default)]
    models: RawModels,
    #[serde(default)]
    scheduler: RawScheduler,
    #[serde(default)]
    tools: RawTools,
    #[serde(default)]
    memory: RawMemory,
    #[serde(default)]
    plugins: RawPlugins,
    #[serde(default)]
    server: RawServer,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSocket {
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    mode: Option<String>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModels {
    #[serde(default)]
    main: Option<RawEndpoint>,
    #[serde(default)]
    background: Option<RawEndpoint>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEndpoint {
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    script_file: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    api_key_file: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    stream: Option<bool>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawScheduler {
    #[serde(default)]
    max_concurrent_requests: Option<usize>,
    #[serde(default)]
    pools: Option<Vec<RawPool>>,
    #[serde(default)]
    max_queued_turns: Option<usize>,
    #[serde(default)]
    retry_max_attempts: Option<u32>,
    #[serde(default)]
    pool_workers: Option<usize>,
    #[serde(default)]
    pool_queue_capacity: Option<usize>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPool {
    driver: String,
    model: String,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTools {
    #[serde(default)]
    max_terminal_jobs: Option<usize>,
    #[serde(default)]
    max_notifications: Option<usize>,
    #[serde(default)]
    max_terminal_subagents: Option<usize>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMemory {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    recall_timeout_ms: Option<u64>,
    #[serde(default)]
    recall_recent: Option<usize>,
    #[serde(default)]
    recall_window_chars: Option<usize>,
    #[serde(default)]
    recall_max_items: Option<usize>,
    #[serde(default)]
    inject_max_lines: Option<usize>,
    #[serde(default)]
    inject_max_line_chars: Option<usize>,
    #[serde(default)]
    collector_concurrency: Option<usize>,
    #[serde(default)]
    collector_max_corrections: Option<u32>,
    #[serde(default)]
    collector_max_dispatch: Option<u32>,
    #[serde(default)]
    collector_backoff_base_ms: Option<u64>,
    #[serde(default)]
    collector_backoff_max_ms: Option<u64>,
    #[serde(default)]
    tidy_window_start_hour: Option<u8>,
    #[serde(default)]
    tidy_window_end_hour: Option<u8>,
    #[serde(default)]
    tidy_page_soft_lines: Option<usize>,
    #[serde(default)]
    tidy_shard_soft_lines: Option<usize>,
    #[serde(default)]
    shard_hard_bytes: Option<usize>,
    #[serde(default)]
    shard_hard_lines: Option<usize>,
    #[serde(default)]
    change_block_detail_max_entries: Option<usize>,
    #[serde(default)]
    change_block_file_list_max_pages: Option<usize>,
    #[serde(default)]
    change_block_max_bytes: Option<usize>,
    #[serde(default)]
    change_block_summary_max_chars: Option<usize>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPlugins {
    #[serde(default)]
    defaults: BTreeMap<String, RawPluginDefault>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPluginDefault {
    #[serde(default)]
    config: Option<toml::Value>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawServer {
    #[serde(default)]
    outbound_queue_capacity: Option<usize>,
    #[serde(default)]
    max_connections: Option<usize>,
    #[serde(default)]
    shutdown_timeout_ms: Option<u64>,
}

fn parse_mode(raw: Option<&str>) -> Result<u32, ConfigError> {
    let Some(raw) = raw else {
        return Ok(0o600);
    };
    let trimmed = raw.trim();
    let digits = trimmed
        .strip_prefix("0o")
        .or_else(|| trimmed.strip_prefix('0'))
        .unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|byte| (b'0'..=b'7').contains(&byte)) {
        return Err(ConfigError::new(format!(
            "socket.mode must be an octal permission string: {raw:?}"
        )));
    }
    let value = u32::from_str_radix(digits, 8)
        .map_err(|_| ConfigError::new(format!("invalid socket.mode: {raw:?}")))?;
    if value > 0o777 {
        return Err(ConfigError::new(format!(
            "socket.mode must be within 0000..=0777: {raw:?}"
        )));
    }
    Ok(value)
}

fn endpoint_from_raw(raw: RawEndpoint) -> Result<ModelEndpointConfig, ConfigError> {
    let kind = match raw.kind.as_deref().unwrap_or("mock") {
        "mock" => ModelKind::Mock,
        "rig" => ModelKind::Rig,
        other => {
            return Err(ConfigError::new(format!(
                "models kind must be mock or rig, got {other:?}"
            )));
        }
    };
    match kind {
        ModelKind::Mock => {
            if raw.provider.is_some()
                || raw.model.is_some()
                || raw.api_key_env.is_some()
                || raw.api_key_file.is_some()
                || raw.base_url.is_some()
                || raw.timeout_ms.is_some()
            {
                return Err(ConfigError::new(
                    "mock model accepts only kind and optional script_file",
                ));
            }
            Ok(ModelEndpointConfig {
                kind,
                script_file: raw.script_file.map(PathBuf::from),
                ..ModelEndpointConfig::default()
            })
        }
        ModelKind::Rig => {
            if raw.script_file.is_some() {
                return Err(ConfigError::new("rig model does not accept script_file"));
            }
            let provider = raw
                .provider
                .unwrap_or_else(|| "openai_compatible".to_owned());
            if agos_model_rig::RigProvider::parse(&provider).is_none() {
                return Err(ConfigError::new(format!(
                    "unknown rig provider {provider:?}"
                )));
            }
            let model = raw
                .model
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| ConfigError::new("rig model requires non-empty model"))?;
            if raw.api_key_env.is_some() == raw.api_key_file.is_some() {
                return Err(ConfigError::new(
                    "rig model requires exactly one of api_key_env or api_key_file",
                ));
            }
            if raw
                .api_key_env
                .as_deref()
                .is_some_and(|value| value.trim().is_empty())
            {
                return Err(ConfigError::new("api_key_env must not be empty"));
            }
            if raw
                .base_url
                .as_deref()
                .is_some_and(|value| value.trim().is_empty())
            {
                return Err(ConfigError::new("base_url must not be empty"));
            }
            if raw.timeout_ms == Some(0) {
                return Err(ConfigError::new("timeout_ms must be greater than zero"));
            }
            Ok(ModelEndpointConfig {
                kind,
                script_file: None,
                provider,
                model: Some(model),
                api_key_env: raw.api_key_env,
                api_key_file: raw.api_key_file.map(PathBuf::from),
                base_url: raw.base_url,
                timeout_ms: raw.timeout_ms,
                stream: raw.stream.unwrap_or(true),
            })
        }
    }
}

impl RawConfig {
    fn into_config(self) -> Result<ServerConfig, ConfigError> {
        if self.home.trim().is_empty() {
            return Err(ConfigError::new("home must not be empty"));
        }
        let home = PathBuf::from(self.home);
        let mode = parse_mode(self.socket.mode.as_deref())?;
        let socket = SocketConfig {
            path: self
                .socket
                .path
                .filter(|path| !path.trim().is_empty())
                .map(PathBuf::from),
            mode,
        };

        let main = match self.models.main {
            Some(raw) => endpoint_from_raw(raw)?,
            None => ModelEndpointConfig::default(),
        };
        let background = match self.models.background {
            Some(raw) => Some(endpoint_from_raw(raw)?),
            None => None,
        };
        let models = ModelsConfig { main, background };

        let defaults = SchedulerSettings::default();
        let pools = match self.scheduler.pools {
            Some(pools) => pools
                .into_iter()
                .map(|pool| {
                    if pool.driver.trim().is_empty() || pool.model.trim().is_empty() {
                        return Err(ConfigError::new(
                            "scheduler pool driver/model must not be empty",
                        ));
                    }
                    Ok(PoolConfig {
                        driver: pool.driver,
                        model: pool.model,
                        limit: pool.limit.unwrap_or(0),
                    })
                })
                .collect::<Result<Vec<_>, ConfigError>>()?,
            None => defaults.pools,
        };
        let max_queued_turns = self
            .scheduler
            .max_queued_turns
            .unwrap_or(defaults.max_queued_turns);
        if max_queued_turns == 0 {
            return Err(ConfigError::new("scheduler.max_queued_turns must be > 0"));
        }
        let retry_max_attempts = self
            .scheduler
            .retry_max_attempts
            .unwrap_or(defaults.retry_max_attempts);
        if !(1..=10).contains(&retry_max_attempts) {
            return Err(ConfigError::new(
                "scheduler.retry_max_attempts must be within 1..=10",
            ));
        }
        let pool_workers = self.scheduler.pool_workers.unwrap_or(defaults.pool_workers);
        if pool_workers == 0 {
            return Err(ConfigError::new("scheduler.pool_workers must be >= 1"));
        }
        if self.scheduler.pool_queue_capacity == Some(0) {
            return Err(ConfigError::new(
                "scheduler.pool_queue_capacity must be >= 1",
            ));
        }
        let scheduler = SchedulerSettings {
            max_concurrent_requests: self
                .scheduler
                .max_concurrent_requests
                .unwrap_or(defaults.max_concurrent_requests),
            pools,
            max_queued_turns,
            retry_max_attempts,
            pool_workers,
            pool_queue_capacity: self.scheduler.pool_queue_capacity,
        };

        let tool_defaults = ToolsSettings::default();
        let tools = ToolsSettings {
            max_terminal_jobs: self
                .tools
                .max_terminal_jobs
                .unwrap_or(tool_defaults.max_terminal_jobs),
            max_notifications: self
                .tools
                .max_notifications
                .unwrap_or(tool_defaults.max_notifications),
            max_terminal_subagents: self
                .tools
                .max_terminal_subagents
                .unwrap_or(tool_defaults.max_terminal_subagents),
        };
        if tools.max_terminal_jobs == 0
            || tools.max_notifications == 0
            || tools.max_terminal_subagents == 0
        {
            return Err(ConfigError::new("tools retention bounds must be >= 1"));
        }

        let mut memory_config = MemoryConfig::default();
        let raw_memory = self.memory;
        if let Some(value) = raw_memory.recall_timeout_ms {
            memory_config.recall_timeout_ms = value;
        }
        if let Some(value) = raw_memory.recall_recent {
            memory_config.recall_recent = value;
        }
        if let Some(value) = raw_memory.recall_window_chars {
            memory_config.recall_window_chars = value;
        }
        if let Some(value) = raw_memory.recall_max_items {
            memory_config.recall_max_items = value;
        }
        if let Some(value) = raw_memory.inject_max_lines {
            memory_config.inject_max_lines = value;
        }
        if let Some(value) = raw_memory.inject_max_line_chars {
            memory_config.inject_max_line_chars = value;
        }
        if let Some(value) = raw_memory.collector_concurrency {
            memory_config.collector_concurrency = value;
        }
        if let Some(value) = raw_memory.collector_max_corrections {
            memory_config.collector_max_corrections = value;
        }
        if let Some(value) = raw_memory.collector_max_dispatch {
            memory_config.collector_max_dispatch = value;
        }
        if let Some(value) = raw_memory.collector_backoff_base_ms {
            memory_config.collector_backoff_base_ms = value;
        }
        if let Some(value) = raw_memory.collector_backoff_max_ms {
            memory_config.collector_backoff_max_ms = value;
        }
        if let Some(value) = raw_memory.tidy_window_start_hour {
            memory_config.tidy_window_start_hour = value;
        }
        if let Some(value) = raw_memory.tidy_window_end_hour {
            memory_config.tidy_window_end_hour = value;
        }
        if let Some(value) = raw_memory.tidy_page_soft_lines {
            memory_config.tidy_page_soft_lines = value;
        }
        if let Some(value) = raw_memory.tidy_shard_soft_lines {
            memory_config.tidy_shard_soft_lines = value;
        }
        if let Some(value) = raw_memory.shard_hard_bytes {
            memory_config.shard_hard_bytes = value;
        }
        if let Some(value) = raw_memory.shard_hard_lines {
            memory_config.shard_hard_lines = value;
        }
        if let Some(value) = raw_memory.change_block_detail_max_entries {
            memory_config.change_block_detail_max_entries = value;
        }
        if let Some(value) = raw_memory.change_block_file_list_max_pages {
            memory_config.change_block_file_list_max_pages = value;
        }
        if let Some(value) = raw_memory.change_block_max_bytes {
            memory_config.change_block_max_bytes = value;
        }
        if let Some(value) = raw_memory.change_block_summary_max_chars {
            memory_config.change_block_summary_max_chars = value;
        }
        memory_config
            .validate()
            .map_err(|error| ConfigError::new(format!("invalid memory config: {error}")))?;
        let memory = MemorySettings {
            enabled: raw_memory.enabled.unwrap_or(true),
            config: memory_config,
        };

        let server_defaults = RuntimeSettings::default();
        let outbound_queue_capacity = self
            .server
            .outbound_queue_capacity
            .unwrap_or(server_defaults.outbound_queue_capacity);
        if outbound_queue_capacity == 0 {
            return Err(ConfigError::new(
                "server.outbound_queue_capacity must be >= 1",
            ));
        }
        let shutdown_timeout_ms = self
            .server
            .shutdown_timeout_ms
            .unwrap_or(server_defaults.shutdown_timeout_ms);
        if shutdown_timeout_ms == 0 {
            return Err(ConfigError::new("server.shutdown_timeout_ms must be > 0"));
        }
        if self.server.max_connections == Some(0) {
            return Err(ConfigError::new("server.max_connections must be >= 1"));
        }
        let server = RuntimeSettings {
            outbound_queue_capacity,
            max_connections: self.server.max_connections,
            shutdown_timeout_ms,
        };

        let mut plugin_defaults = BTreeMap::new();
        for (plugin_id, raw) in self.plugins.defaults {
            agos_domain::PluginId::new(plugin_id.clone()).map_err(|error| {
                ConfigError::new(format!("plugins.defaults.{plugin_id}: {error}"))
            })?;
            let config = match raw.config {
                None => JsonValue::Object(BTreeMap::new()),
                Some(value) => {
                    let raw = serde_json::to_value(value).map_err(|error| {
                        ConfigError::new(format!("plugins.defaults.{plugin_id}.config: {error}"))
                    })?;
                    serde_json::from_value(raw).map_err(|error| {
                        ConfigError::new(format!("plugins.defaults.{plugin_id}.config: {error}"))
                    })?
                }
            };
            agos_domain::validate_plugin_config(&config).map_err(|error| {
                ConfigError::new(format!("plugins.defaults.{plugin_id}.config: {error}"))
            })?;
            plugin_defaults.insert(plugin_id, config);
        }
        let plugins = PluginsSettings {
            defaults: plugin_defaults,
        };
        Ok(ServerConfig {
            home,
            socket,
            models,
            scheduler,
            tools,
            memory,
            plugins,
            server,
        })
    }
}
