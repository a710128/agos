//! Server CLI, environment, and config.toml resolution.
//!
//! Spec: docs/architecture/kernel.md

use agos_kernel::{ModelPoolConfig, SchedulerConfig};
use agos_model::MockScript;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Minimum log level accepted by the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    /// Only errors are logged.
    Error,
    /// Warnings and errors are logged.
    Warn,
    /// Informational messages, warnings, and errors are logged.
    Info,
    /// All diagnostic messages are logged.
    Debug,
}

impl LogLevel {
    /// Parse a wire/config log level string.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value {
            "error" => Ok(Self::Error),
            "warn" => Ok(Self::Warn),
            "info" => Ok(Self::Info),
            "debug" => Ok(Self::Debug),
            other => Err(ConfigError::new(format!(
                "invalid log_level {other:?}: expected one of error, warn, info, debug"
            ))),
        }
    }

    /// Canonical lowercase name for this level.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
        }
    }
}

/// Errors produced while resolving server configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Command-line arguments accepted by the server binary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliArgs {
    /// `--home` override.
    pub home: Option<PathBuf>,
    /// `--socket` override.
    pub socket: Option<PathBuf>,
    /// `--config` override.
    pub config: Option<PathBuf>,
    /// `--mock-script` override.
    pub mock_script: Option<PathBuf>,
}

/// Process environment values used for server configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnvVars {
    /// `AGOS_HOME`.
    pub agos_home: Option<PathBuf>,
    /// `AGOS_SOCKET`.
    pub agos_socket: Option<PathBuf>,
    /// `AGOS_MOCK_SCRIPT`.
    pub agos_mock_script: Option<PathBuf>,
    /// `AGOS_LOG_LEVEL`.
    pub agos_log_level: Option<String>,
    /// `AGOS_SCHEDULER_MAX_CONCURRENT_REQUESTS`.
    pub agos_scheduler_max_concurrent_requests: Option<String>,
    /// `AGOS_SCHEDULER_MAX_QUEUED_TURNS`.
    pub agos_scheduler_max_queued_turns: Option<String>,
    /// `AGOS_RETRY_MAX_RETRY_ATTEMPTS`.
    pub agos_retry_max_retry_attempts: Option<String>,
    /// `AGOS_RETRY_MAX_TIMEOUT_RETRIES`.
    pub agos_retry_max_timeout_retries: Option<String>,
    /// `AGOS_RETRY_INITIAL_DELAY_MS`.
    pub agos_retry_initial_delay_ms: Option<String>,
    /// `AGOS_RETRY_BACKOFF_MULTIPLIER`.
    pub agos_retry_backoff_multiplier: Option<String>,
    /// `AGOS_RETRY_MAX_DELAY_MS`.
    pub agos_retry_max_delay_ms: Option<String>,
    /// `AGOS_RETRY_JITTER_FRACTION`.
    pub agos_retry_jitter_fraction: Option<String>,
    /// `AGOS_RETRY_RETRY_AFTER_MAX_MS`.
    pub agos_retry_retry_after_max_ms: Option<String>,
    /// `AGOS_RECOVERY_MAX_RESTART_RESUME_ATTEMPTS`.
    pub agos_recovery_max_restart_resume_attempts: Option<String>,
    /// Platform user home directory (`HOME`).
    pub home_dir: Option<PathBuf>,
    /// `XDG_STATE_HOME` on Linux.
    pub xdg_state_home: Option<PathBuf>,
}

impl EnvVars {
    /// Construct an empty environment for deterministic tests.
    pub fn new() -> Self {
        Self::default()
    }

    /// Capture the current process environment.
    pub fn from_process() -> Self {
        Self {
            agos_home: non_empty_env_path("AGOS_HOME"),
            agos_socket: non_empty_env_path("AGOS_SOCKET"),
            agos_mock_script: non_empty_env_path("AGOS_MOCK_SCRIPT"),
            agos_log_level: non_empty_env_string("AGOS_LOG_LEVEL"),
            agos_scheduler_max_concurrent_requests: non_empty_env_string(
                "AGOS_SCHEDULER_MAX_CONCURRENT_REQUESTS",
            ),
            agos_scheduler_max_queued_turns: non_empty_env_string(
                "AGOS_SCHEDULER_MAX_QUEUED_TURNS",
            ),
            agos_retry_max_retry_attempts: non_empty_env_string("AGOS_RETRY_MAX_RETRY_ATTEMPTS"),
            agos_retry_max_timeout_retries: non_empty_env_string("AGOS_RETRY_MAX_TIMEOUT_RETRIES"),
            agos_retry_initial_delay_ms: non_empty_env_string("AGOS_RETRY_INITIAL_DELAY_MS"),
            agos_retry_backoff_multiplier: non_empty_env_string("AGOS_RETRY_BACKOFF_MULTIPLIER"),
            agos_retry_max_delay_ms: non_empty_env_string("AGOS_RETRY_MAX_DELAY_MS"),
            agos_retry_jitter_fraction: non_empty_env_string("AGOS_RETRY_JITTER_FRACTION"),
            agos_retry_retry_after_max_ms: non_empty_env_string("AGOS_RETRY_RETRY_AFTER_MAX_MS"),
            agos_recovery_max_restart_resume_attempts: non_empty_env_string(
                "AGOS_RECOVERY_MAX_RESTART_RESUME_ATTEMPTS",
            ),
            home_dir: non_empty_env_path("HOME"),
            xdg_state_home: non_empty_env_path("XDG_STATE_HOME"),
        }
    }
}

fn non_empty_env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn non_empty_env_string(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// Parse server CLI arguments.
///
/// Supported options are `--home`, `--socket`, `--config`, and `--mock-script`,
/// each accepting a separate value or a `--name=value` form.
pub fn parse_cli_args<I, S>(args: I) -> Result<CliArgs, ConfigError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut cli = CliArgs::default();
    let mut iter = args.into_iter().map(Into::into).peekable();
    while let Some(arg) = iter.next() {
        let (flag, inline_value) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => {
                (flag.to_owned(), Some(value.to_owned()))
            }
            _ => (arg.clone(), None),
        };
        let known = matches!(
            flag.as_str(),
            "--home" | "--socket" | "--config" | "--mock-script"
        );
        if !known {
            return Err(ConfigError::new(format!(
                "unknown argument {arg:?}; usage: agos-server [--home PATH] [--socket PATH] [--config PATH] [--mock-script PATH]"
            )));
        }
        let value = match inline_value {
            Some(value) => value,
            None => iter
                .next()
                .ok_or_else(|| ConfigError::new(format!("missing value for argument {flag}")))?,
        };
        if value.is_empty() {
            return Err(ConfigError::new(format!("empty value for argument {flag}")));
        }
        let path = PathBuf::from(value);
        match flag.as_str() {
            "--home" => cli.home = Some(path),
            "--socket" => cli.socket = Some(path),
            "--config" => cli.config = Some(path),
            "--mock-script" => cli.mock_script = Some(path),
            _ => unreachable!("known flag matched above"),
        }
    }
    Ok(cli)
}

/// Fully resolved server configuration with a validated Mock script.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerConfig {
    /// Resolved Agos home directory.
    pub home: PathBuf,
    /// Resolved Unix domain socket path.
    pub socket: PathBuf,
    /// Path to the effective config file location (which may not exist).
    pub config_path: PathBuf,
    /// Resolved Mock script path.
    pub mock_script_path: PathBuf,
    /// Parsed and validated Mock script.
    pub mock_script: MockScript,
    /// Effective log level.
    pub log_level: LogLevel,
    /// Effective scheduler policy configuration.
    pub scheduler: SchedulerConfig,
    /// Maximum automatic restart-resume attempts per trigger cycle.
    pub recovery_max_restart_resume_attempts: u32,
}

#[derive(Debug, Default, Clone)]
struct FileConfig {
    socket: Option<String>,
    mock_script: Option<String>,
    log_level: Option<String>,
    scheduler: Option<SchedulerFileConfig>,
    retry: Option<RetryFileConfig>,
    recovery: Option<RecoveryFileConfig>,
}

#[derive(Debug, Default, Clone)]
struct SchedulerFileConfig {
    max_concurrent_requests: Option<i64>,
    max_queued_turns: Option<i64>,
    model_pools: Option<Vec<ModelPoolConfig>>,
}

#[derive(Debug, Default, Clone)]
struct RetryFileConfig {
    max_retry_attempts: Option<i64>,
    max_timeout_retries: Option<i64>,
    initial_delay_ms: Option<i64>,
    backoff_multiplier: Option<i64>,
    max_delay_ms: Option<i64>,
    jitter_fraction: Option<f64>,
    retry_after_max_ms: Option<i64>,
}

#[derive(Debug, Default, Clone)]
struct RecoveryFileConfig {
    max_restart_resume_attempts: Option<i64>,
}

impl ServerConfig {
    /// Resolve configuration from the current process environment.
    pub fn resolve_from_process(cli: &CliArgs) -> Result<Self, ConfigError> {
        let cwd = std::env::current_dir().map_err(|error| {
            ConfigError::new(format!("cannot determine current directory: {error}"))
        })?;
        Self::resolve(cli, &EnvVars::from_process(), &cwd)
    }

    /// Resolve configuration with injected environment and working directory.
    pub fn resolve(cli: &CliArgs, env: &EnvVars, cwd: &Path) -> Result<Self, ConfigError> {
        let home = resolve_home(cli, env, cwd)?;
        let config_path = match &cli.config {
            Some(path) => absolute(cwd, path),
            None => home.join("config.toml"),
        };
        let explicit_config = cli.config.is_some();
        let file_config = read_config_file(&config_path, explicit_config)?;
        let config_dir = config_path.parent().unwrap_or(cwd);

        let socket = if let Some(path) = &cli.socket {
            resolve_socket_path(path, cwd, "socket", "--socket")?
        } else if let Some(path) = env
            .agos_socket
            .as_deref()
            .filter(|path| !path.as_os_str().is_empty())
        {
            resolve_socket_path(path, cwd, "socket", "AGOS_SOCKET")?
        } else if let Some(raw) = &file_config.socket {
            let path = PathBuf::from(raw);
            if path.is_absolute() {
                path
            } else {
                if raw.is_empty() {
                    return Err(ConfigError::new("config key socket must not be empty"));
                }
                home.join(path)
            }
        } else {
            home.join("run").join("agos.sock")
        };

        let log_level = if let Some(value) = env
            .agos_log_level
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            LogLevel::parse(value)
                .map_err(|error| ConfigError::new(format!("invalid AGOS_LOG_LEVEL: {error}")))?
        } else if let Some(value) = &file_config.log_level {
            LogLevel::parse(value).map_err(|error| {
                ConfigError::new(format!("invalid config.toml log_level: {error}"))
            })?
        } else {
            LogLevel::Info
        };

        let mock_script_path = if let Some(path) = &cli.mock_script {
            resolve_mock_script_cli_path(path, cwd, "--mock-script")?
        } else if let Some(path) = env
            .agos_mock_script
            .as_deref()
            .filter(|path| !path.as_os_str().is_empty())
        {
            resolve_mock_script_cli_path(path, cwd, "AGOS_MOCK_SCRIPT")?
        } else if let Some(raw) = &file_config.mock_script {
            if raw.is_empty() {
                return Err(ConfigError::new("config key mock_script must not be empty"));
            }
            let path = PathBuf::from(raw);
            if path.is_absolute() {
                path
            } else {
                config_dir.join(path)
            }
        } else {
            return Err(ConfigError::new(
                "mock_script is required: set --mock-script, AGOS_MOCK_SCRIPT, or mock_script in config.toml",
            ));
        };

        let mock_script = load_mock_script(&mock_script_path)?;
        let scheduler = resolve_scheduler(&file_config, env)?;
        let recovery_max_restart_resume_attempts = resolve_recovery(&file_config, env)?;

        Ok(Self {
            home,
            socket,
            config_path,
            mock_script_path,
            mock_script,
            log_level,
            scheduler,
            recovery_max_restart_resume_attempts,
        })
    }
}

fn resolve_scheduler(file: &FileConfig, env: &EnvVars) -> Result<SchedulerConfig, ConfigError> {
    let mut scheduler = SchedulerConfig::default();
    if let Some(file_scheduler) = &file.scheduler {
        if let Some(value) = file_scheduler.max_concurrent_requests {
            scheduler.max_concurrent_requests =
                non_negative_usize(value, "scheduler.max_concurrent_requests")?;
        }
        if let Some(value) = file_scheduler.max_queued_turns {
            scheduler.max_queued_turns = non_negative_usize(value, "scheduler.max_queued_turns")?;
        }
        if let Some(pools) = &file_scheduler.model_pools {
            scheduler.model_pools = pools.clone();
        }
    }
    if let Some(raw) = non_empty(env.agos_scheduler_max_concurrent_requests.as_deref()) {
        scheduler.max_concurrent_requests =
            parse_env_usize("AGOS_SCHEDULER_MAX_CONCURRENT_REQUESTS", raw)?;
    }
    if let Some(raw) = non_empty(env.agos_scheduler_max_queued_turns.as_deref()) {
        scheduler.max_queued_turns = parse_env_usize("AGOS_SCHEDULER_MAX_QUEUED_TURNS", raw)?;
    }
    if let Some(file_retry) = &file.retry {
        let retry = &mut scheduler.retry;
        if let Some(value) = file_retry.max_retry_attempts {
            retry.max_retry_attempts = value;
        }
        if let Some(value) = file_retry.max_timeout_retries {
            retry.max_timeout_retries = value;
        }
        if let Some(value) = file_retry.initial_delay_ms {
            retry.initial_delay_ms = non_negative_u64(value, "retry.initial_delay_ms")?;
        }
        if let Some(value) = file_retry.backoff_multiplier {
            retry.backoff_multiplier = at_least_one_u64(value, "retry.backoff_multiplier")?;
        }
        if let Some(value) = file_retry.max_delay_ms {
            retry.max_delay_ms = at_least_one_u64(value, "retry.max_delay_ms")?;
        }
        if let Some(value) = file_retry.jitter_fraction {
            validate_jitter(value, "retry.jitter_fraction")?;
            retry.jitter_fraction = value;
        }
        if let Some(value) = file_retry.retry_after_max_ms {
            retry.retry_after_max_ms = non_negative_u64(value, "retry.retry_after_max_ms")?;
        }
    }
    let retry = &mut scheduler.retry;
    if let Some(raw) = non_empty(env.agos_retry_max_retry_attempts.as_deref()) {
        retry.max_retry_attempts = parse_env_i64("AGOS_RETRY_MAX_RETRY_ATTEMPTS", raw)?;
    }
    if let Some(raw) = non_empty(env.agos_retry_max_timeout_retries.as_deref()) {
        retry.max_timeout_retries = parse_env_i64("AGOS_RETRY_MAX_TIMEOUT_RETRIES", raw)?;
    }
    if let Some(raw) = non_empty(env.agos_retry_initial_delay_ms.as_deref()) {
        retry.initial_delay_ms = parse_env_u64("AGOS_RETRY_INITIAL_DELAY_MS", raw)?;
    }
    if let Some(raw) = non_empty(env.agos_retry_backoff_multiplier.as_deref()) {
        let value = parse_env_u64("AGOS_RETRY_BACKOFF_MULTIPLIER", raw)?;
        if value < 1 {
            return Err(ConfigError::new(
                "AGOS_RETRY_BACKOFF_MULTIPLIER must be >= 1",
            ));
        }
        retry.backoff_multiplier = value;
    }
    if let Some(raw) = non_empty(env.agos_retry_max_delay_ms.as_deref()) {
        let value = parse_env_u64("AGOS_RETRY_MAX_DELAY_MS", raw)?;
        if value < 1 {
            return Err(ConfigError::new("AGOS_RETRY_MAX_DELAY_MS must be >= 1"));
        }
        retry.max_delay_ms = value;
    }
    if let Some(raw) = non_empty(env.agos_retry_jitter_fraction.as_deref()) {
        let value: f64 = raw.parse().map_err(|_| {
            ConfigError::new(format!(
                "invalid AGOS_RETRY_JITTER_FRACTION {raw:?}: expected a number"
            ))
        })?;
        validate_jitter(value, "AGOS_RETRY_JITTER_FRACTION")?;
        retry.jitter_fraction = value;
    }
    if let Some(raw) = non_empty(env.agos_retry_retry_after_max_ms.as_deref()) {
        retry.retry_after_max_ms = parse_env_u64("AGOS_RETRY_RETRY_AFTER_MAX_MS", raw)?;
    }
    scheduler.validate().map_err(|error| {
        ConfigError::new(format!("invalid scheduler/retry configuration: {error}"))
    })?;
    Ok(scheduler)
}

fn resolve_recovery(file: &FileConfig, env: &EnvVars) -> Result<u32, ConfigError> {
    let mut attempts = 10_u32;
    if let Some(recovery) = &file.recovery
        && let Some(value) = recovery.max_restart_resume_attempts
    {
        attempts = non_negative_u32(value, "recovery.max_restart_resume_attempts")?;
    }
    if let Some(raw) = non_empty(env.agos_recovery_max_restart_resume_attempts.as_deref()) {
        let value = parse_env_u64("AGOS_RECOVERY_MAX_RESTART_RESUME_ATTEMPTS", raw)?;
        attempts = u32::try_from(value).map_err(|_| {
            ConfigError::new("AGOS_RECOVERY_MAX_RESTART_RESUME_ATTEMPTS does not fit in u32")
        })?;
    }
    Ok(attempts)
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.filter(|value| !value.is_empty())
}

fn non_negative_usize(value: i64, key: &str) -> Result<usize, ConfigError> {
    let value =
        u64::try_from(value).map_err(|_| ConfigError::new(format!("{key} must be >= 0")))?;
    usize::try_from(value)
        .map_err(|_| ConfigError::new(format!("{key} is too large for this platform")))
}

fn non_negative_u64(value: i64, key: &str) -> Result<u64, ConfigError> {
    u64::try_from(value).map_err(|_| ConfigError::new(format!("{key} must be >= 0")))
}

fn at_least_one_u64(value: i64, key: &str) -> Result<u64, ConfigError> {
    let value =
        u64::try_from(value).map_err(|_| ConfigError::new(format!("{key} must be >= 1")))?;
    if value < 1 {
        return Err(ConfigError::new(format!("{key} must be >= 1")));
    }
    Ok(value)
}

fn non_negative_u32(value: i64, key: &str) -> Result<u32, ConfigError> {
    let value =
        u64::try_from(value).map_err(|_| ConfigError::new(format!("{key} must be >= 0")))?;
    u32::try_from(value).map_err(|_| ConfigError::new(format!("{key} is too large")))
}

fn validate_jitter(value: f64, key: &str) -> Result<(), ConfigError> {
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(ConfigError::new(format!("{key} must be in 0.0..=1.0")));
    }
    Ok(())
}

fn parse_env_i64(name: &str, raw: &str) -> Result<i64, ConfigError> {
    raw.parse::<i64>()
        .map_err(|_| ConfigError::new(format!("invalid {name} {raw:?}: expected an integer")))
}

fn parse_env_u64(name: &str, raw: &str) -> Result<u64, ConfigError> {
    raw.parse::<u64>().map_err(|_| {
        ConfigError::new(format!(
            "invalid {name} {raw:?}: expected a non-negative integer"
        ))
    })
}

fn parse_env_usize(name: &str, raw: &str) -> Result<usize, ConfigError> {
    let value = parse_env_u64(name, raw)?;
    usize::try_from(value)
        .map_err(|_| ConfigError::new(format!("{name} is too large for this platform")))
}

fn resolve_socket_path(
    path: &Path,
    cwd: &Path,
    key: &str,
    source: &str,
) -> Result<PathBuf, ConfigError> {
    if path.as_os_str().is_empty() {
        return Err(ConfigError::new(format!(
            "{key} from {source} must not be empty"
        )));
    }
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    })
}

fn resolve_mock_script_cli_path(
    path: &Path,
    cwd: &Path,
    source: &str,
) -> Result<PathBuf, ConfigError> {
    if path.as_os_str().is_empty() {
        return Err(ConfigError::new(format!(
            "mock_script from {source} must not be empty"
        )));
    }
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    })
}

fn absolute(cwd: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    }
}

fn resolve_home(cli: &CliArgs, env: &EnvVars, cwd: &Path) -> Result<PathBuf, ConfigError> {
    if let Some(home) = cli
        .home
        .as_deref()
        .filter(|path| !path.as_os_str().is_empty())
    {
        return Ok(absolute(cwd, home));
    }
    if let Some(home) = env
        .agos_home
        .as_deref()
        .filter(|path| !path.as_os_str().is_empty())
    {
        return Ok(absolute(cwd, home));
    }
    default_home_dir(env)
}

fn default_home_dir(env: &EnvVars) -> Result<PathBuf, ConfigError> {
    #[cfg(target_os = "macos")]
    {
        let home = env
            .home_dir
            .as_deref()
            .filter(|path| !path.as_os_str().is_empty())
            .ok_or_else(|| {
                ConfigError::new("cannot resolve the platform home directory: HOME is not set")
            })?;
        Ok(home
            .join("Library")
            .join("Application Support")
            .join("agos"))
    }
    #[cfg(not(target_os = "macos"))]
    {
        if let Some(xdg) = env
            .xdg_state_home
            .as_deref()
            .filter(|path| !path.as_os_str().is_empty())
        {
            Ok(xdg.join("agos"))
        } else {
            let home = env
                .home_dir
                .as_deref()
                .filter(|path| !path.as_os_str().is_empty())
                .ok_or_else(|| {
                    ConfigError::new(
                        "cannot resolve the platform home directory: HOME and XDG_STATE_HOME are not set",
                    )
                })?;
            Ok(home.join(".local").join("state").join("agos"))
        }
    }
}

fn config_error(path: &Path, message: impl Into<String>) -> ConfigError {
    ConfigError::new(format!(
        "invalid config file {}: {}",
        path.display(),
        message.into()
    ))
}

fn read_config_file(path: &Path, explicit: bool) -> Result<FileConfig, ConfigError> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if explicit {
                return Err(ConfigError::new(format!(
                    "config file not found: {}",
                    path.display()
                )));
            }
            return Ok(FileConfig::default());
        }
        Err(error) => {
            return Err(ConfigError::new(format!(
                "failed to read config file {}: {error}",
                path.display()
            )));
        }
    };
    let table: toml::Table = toml::from_str(&text).map_err(|error| {
        ConfigError::new(format!("invalid config file {}: {error}", path.display()))
    })?;
    let mut config = FileConfig::default();
    for (key, value) in table {
        match key.as_str() {
            "socket" | "mock_script" | "log_level" => {
                let string = match value {
                    toml::Value::String(value) => value,
                    other => {
                        return Err(ConfigError::new(format!(
                            "invalid config file {}: key {key:?} must be a string, got {}",
                            path.display(),
                            other.type_str()
                        )));
                    }
                };
                match key.as_str() {
                    "socket" => config.socket = Some(string),
                    "mock_script" => config.mock_script = Some(string),
                    "log_level" => config.log_level = Some(string),
                    _ => unreachable!(),
                }
            }
            "scheduler" => {
                let table = expect_table(path, "scheduler", value)?;
                config.scheduler = Some(parse_scheduler_file(path, &table)?);
            }
            "retry" => {
                let table = expect_table(path, "retry", value)?;
                config.retry = Some(parse_retry_file(path, &table)?);
            }
            "recovery" => {
                let table = expect_table(path, "recovery", value)?;
                config.recovery = Some(parse_recovery_file(path, &table)?);
            }
            other => {
                return Err(ConfigError::new(format!(
                    "invalid config file {}: unknown key {other:?}",
                    path.display()
                )));
            }
        }
    }
    Ok(config)
}

fn expect_table(path: &Path, key: &str, value: toml::Value) -> Result<toml::Table, ConfigError> {
    match value {
        toml::Value::Table(table) => Ok(table),
        other => Err(config_error(
            path,
            format!("key {key:?} must be a table, got {}", other.type_str()),
        )),
    }
}

fn expect_int(path: &Path, key: &str, value: &toml::Value) -> Result<i64, ConfigError> {
    match value {
        toml::Value::Integer(value) => Ok(*value),
        other => Err(config_error(
            path,
            format!("key {key:?} must be an integer, got {}", other.type_str()),
        )),
    }
}

fn expect_string(path: &Path, key: &str, value: &toml::Value) -> Result<String, ConfigError> {
    match value {
        toml::Value::String(value) => Ok(value.clone()),
        other => Err(config_error(
            path,
            format!("key {key:?} must be a string, got {}", other.type_str()),
        )),
    }
}

fn parse_scheduler_file(
    path: &Path,
    table: &toml::Table,
) -> Result<SchedulerFileConfig, ConfigError> {
    let mut out = SchedulerFileConfig::default();
    for (key, value) in table {
        match key.as_str() {
            "max_concurrent_requests" => {
                out.max_concurrent_requests = Some(expect_int(
                    path,
                    "scheduler.max_concurrent_requests",
                    value,
                )?);
            }
            "max_queued_turns" => {
                out.max_queued_turns = Some(expect_int(path, "scheduler.max_queued_turns", value)?);
            }
            "model_pools" => {
                let pools = match value {
                    toml::Value::Array(items) => items,
                    other => {
                        return Err(config_error(
                            path,
                            format!(
                                "key \"scheduler.model_pools\" must be an array, got {}",
                                other.type_str()
                            ),
                        ));
                    }
                };
                let mut parsed = Vec::new();
                for (index, item) in pools.iter().enumerate() {
                    let table = match item {
                        toml::Value::Table(table) => table,
                        other => {
                            return Err(config_error(
                                path,
                                format!(
                                    "scheduler.model_pools[{index}] must be a table, got {}",
                                    other.type_str()
                                ),
                            ));
                        }
                    };
                    parsed.push(parse_model_pool(path, index, table)?);
                }
                out.model_pools = Some(parsed);
            }
            other => {
                return Err(config_error(
                    path,
                    format!("unknown key \"scheduler.{other}\""),
                ));
            }
        }
    }
    Ok(out)
}

fn parse_model_pool(
    path: &Path,
    index: usize,
    table: &toml::Table,
) -> Result<ModelPoolConfig, ConfigError> {
    let mut name = None;
    let mut driver = None;
    let mut model = None;
    let mut max_concurrent_requests = None;
    for (key, value) in table {
        match key.as_str() {
            "name" => name = Some(expect_string(path, "scheduler.model_pools.name", value)?),
            "driver" => driver = Some(expect_string(path, "scheduler.model_pools.driver", value)?),
            "model" => model = Some(expect_string(path, "scheduler.model_pools.model", value)?),
            "max_concurrent_requests" => {
                let raw = expect_int(path, "scheduler.model_pools.max_concurrent_requests", value)?;
                max_concurrent_requests = Some(non_negative_usize(
                    raw,
                    "scheduler.model_pools.max_concurrent_requests",
                )?);
            }
            other => {
                return Err(config_error(
                    path,
                    format!("unknown key \"scheduler.model_pools[{index}].{other}\""),
                ));
            }
        }
    }
    let name = name.ok_or_else(|| {
        config_error(
            path,
            format!("scheduler.model_pools[{index}] missing key \"name\""),
        )
    })?;
    let driver = driver.ok_or_else(|| {
        config_error(
            path,
            format!("scheduler.model_pools[{index}] missing key \"driver\""),
        )
    })?;
    let model = model.ok_or_else(|| {
        config_error(
            path,
            format!("scheduler.model_pools[{index}] missing key \"model\""),
        )
    })?;
    let max_concurrent_requests = max_concurrent_requests.ok_or_else(|| {
        config_error(
            path,
            format!("scheduler.model_pools[{index}] missing key \"max_concurrent_requests\""),
        )
    })?;
    Ok(ModelPoolConfig {
        name,
        driver,
        model,
        max_concurrent_requests,
    })
}

fn parse_retry_file(path: &Path, table: &toml::Table) -> Result<RetryFileConfig, ConfigError> {
    let mut out = RetryFileConfig::default();
    for (key, value) in table {
        match key.as_str() {
            "max_retry_attempts" => {
                out.max_retry_attempts = Some(expect_int(path, "retry.max_retry_attempts", value)?);
            }
            "max_timeout_retries" => {
                out.max_timeout_retries =
                    Some(expect_int(path, "retry.max_timeout_retries", value)?);
            }
            "initial_delay_ms" => {
                out.initial_delay_ms = Some(expect_int(path, "retry.initial_delay_ms", value)?);
            }
            "backoff_multiplier" => {
                out.backoff_multiplier = Some(expect_int(path, "retry.backoff_multiplier", value)?);
            }
            "max_delay_ms" => {
                out.max_delay_ms = Some(expect_int(path, "retry.max_delay_ms", value)?);
            }
            "jitter_fraction" => {
                out.jitter_fraction = Some(match value {
                    toml::Value::Float(value) => *value,
                    toml::Value::Integer(value) => *value as f64,
                    other => {
                        return Err(config_error(
                            path,
                            format!(
                                "key \"retry.jitter_fraction\" must be a float, got {}",
                                other.type_str()
                            ),
                        ));
                    }
                });
            }
            "retry_after_max_ms" => {
                out.retry_after_max_ms = Some(expect_int(path, "retry.retry_after_max_ms", value)?);
            }
            other => {
                return Err(config_error(path, format!("unknown key \"retry.{other}\"")));
            }
        }
    }
    Ok(out)
}

fn parse_recovery_file(
    path: &Path,
    table: &toml::Table,
) -> Result<RecoveryFileConfig, ConfigError> {
    let mut out = RecoveryFileConfig::default();
    for (key, value) in table {
        match key.as_str() {
            "max_restart_resume_attempts" => {
                out.max_restart_resume_attempts = Some(expect_int(
                    path,
                    "recovery.max_restart_resume_attempts",
                    value,
                )?);
            }
            other => {
                return Err(config_error(
                    path,
                    format!("unknown key \"recovery.{other}\""),
                ));
            }
        }
    }
    Ok(out)
}

fn load_mock_script(path: &Path) -> Result<MockScript, ConfigError> {
    let text = fs::read_to_string(path).map_err(|error| {
        ConfigError::new(format!(
            "failed to read mock script {}: {error}",
            path.display()
        ))
    })?;
    MockScript::from_json_str(&text).map_err(|error| {
        ConfigError::new(format!("invalid mock script {}: {error}", path.display()))
    })
}
