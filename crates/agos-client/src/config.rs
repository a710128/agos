//! Client configuration and environment-aware path resolution.
//!
//! Spec: docs/architecture/kernel.md

use std::path::{Path, PathBuf};
use std::time::Duration;

/// Default per-request timeout used by [`ClientConfig::new`].
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Environment values used to resolve the home and socket paths.
///
/// Callers can inject a deterministic value set in tests instead of mutating
/// process environment variables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathEnv {
    /// `AGOS_HOME` environment value.
    pub agos_home: Option<PathBuf>,
    /// `AGOS_SOCKET` environment value.
    pub agos_socket: Option<PathBuf>,
    /// Platform user home directory (`HOME`).
    pub home_dir: Option<PathBuf>,
    /// `XDG_STATE_HOME` environment value (Linux).
    pub xdg_state_home: Option<PathBuf>,
}

impl PathEnv {
    /// Construct an empty environment for deterministic tests.
    pub fn new() -> Self {
        Self::default()
    }

    /// Read the current process environment.
    pub fn from_process() -> Self {
        Self {
            agos_home: env_path("AGOS_HOME"),
            agos_socket: env_path("AGOS_SOCKET"),
            home_dir: env_path("HOME"),
            xdg_state_home: env_path("XDG_STATE_HOME"),
        }
    }
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn non_empty(path: Option<&PathBuf>) -> Option<&Path> {
    path.filter(|path| !path.as_os_str().is_empty())
        .map(PathBuf::as_path)
}

/// Errors returned while resolving the default Agos home directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathError {
    /// The platform home directory could not be determined.
    MissingHomeDirectory,
}

impl std::fmt::Display for PathError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingHomeDirectory => {
                f.write_str("cannot resolve the platform home directory: HOME is not set")
            }
        }
    }
}

impl std::error::Error for PathError {}

/// Platform default Agos home directory.
///
/// macOS uses `~/Library/Application Support/agos`; Linux uses
/// `${XDG_STATE_HOME:-~/.local/state}/agos`.
pub fn default_home_dir(env: &PathEnv) -> Result<PathBuf, PathError> {
    #[cfg(target_os = "macos")]
    {
        let home = non_empty(env.home_dir.as_ref()).ok_or(PathError::MissingHomeDirectory)?;
        Ok(home
            .join("Library")
            .join("Application Support")
            .join("agos"))
    }
    #[cfg(not(target_os = "macos"))]
    {
        if let Some(xdg) = non_empty(env.xdg_state_home.as_ref()) {
            Ok(xdg.join("agos"))
        } else {
            let home = non_empty(env.home_dir.as_ref()).ok_or(PathError::MissingHomeDirectory)?;
            Ok(home.join(".local").join("state").join("agos"))
        }
    }
}

/// Resolve the Agos home directory using `--home` > `AGOS_HOME` > platform default.
pub fn resolve_home(cli_home: Option<&Path>, env: &PathEnv) -> Result<PathBuf, PathError> {
    if let Some(home) = cli_home.filter(|path| !path.as_os_str().is_empty()) {
        return Ok(home.to_path_buf());
    }
    if let Some(home) = non_empty(env.agos_home.as_ref()) {
        return Ok(home.to_path_buf());
    }
    default_home_dir(env)
}

/// Derive the default socket path within an Agos home directory.
pub fn socket_path_for_home(home: &Path) -> PathBuf {
    home.join("run").join("agos.sock")
}

/// Resolve the client socket path using `--socket` > `AGOS_SOCKET` > `<home>/run/agos.sock`.
///
/// Relative `--socket` and `AGOS_SOCKET` values are returned unchanged so they
/// resolve against the process current working directory when connected.
pub fn resolve_socket_path(
    cli_socket: Option<&Path>,
    cli_home: Option<&Path>,
    env: &PathEnv,
) -> Result<PathBuf, PathError> {
    if let Some(socket) = cli_socket.filter(|path| !path.as_os_str().is_empty()) {
        return Ok(socket.to_path_buf());
    }
    if let Some(socket) = non_empty(env.agos_socket.as_ref()) {
        return Ok(socket.to_path_buf());
    }
    Ok(socket_path_for_home(&resolve_home(cli_home, env)?))
}

/// Resolve the client socket path using the current process environment.
pub fn resolve_socket_path_from_process(
    cli_socket: Option<&Path>,
    cli_home: Option<&Path>,
) -> Result<PathBuf, PathError> {
    resolve_socket_path(cli_socket, cli_home, &PathEnv::from_process())
}

/// Configuration for a protocol client connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    /// Unix domain socket path to connect to.
    pub socket_path: PathBuf,
    /// Per-request timeout; `None` waits indefinitely.
    pub request_timeout: Option<Duration>,
}

impl ClientConfig {
    /// Construct a configuration with the default request timeout.
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
        }
    }

    /// Override the per-request timeout (`None` disables it).
    pub fn with_request_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.request_timeout = timeout;
        self
    }
}
