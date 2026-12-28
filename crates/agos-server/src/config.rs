//! Server CLI, environment, and config.toml resolution.
//!
//! Spec: docs/architecture/kernel.md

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

/// Process environment values used for server path and log configuration.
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
            agos_log_level: std::env::var("AGOS_LOG_LEVEL")
                .ok()
                .filter(|value| !value.is_empty()),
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
}

#[derive(Debug, Default)]
struct FileConfig {
    socket: Option<String>,
    mock_script: Option<String>,
    log_level: Option<String>,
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

        Ok(Self {
            home,
            socket,
            config_path,
            mock_script_path,
            mock_script,
            log_level,
        })
    }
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
