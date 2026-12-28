#![allow(dead_code)]

use agos_domain::{DeterministicIdGenerator, Timestamp};
use agos_kernel::Clock;
use agos_server::{CliArgs, EnvVars, Server, ServerConfig, ServerPorts};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);
static NEXT_SERVER_SEED: AtomicU64 = AtomicU64::new(0);

/// Short temporary directory so Unix socket paths stay well below SUN_LEN.
pub struct TempDir {
    pub path: PathBuf,
}

impl TempDir {
    pub fn new(_label: &str) -> Self {
        let id = NEXT_TEMP_ID.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let root = if Path::new("/tmp").is_dir() {
            PathBuf::from("/tmp")
        } else {
            std::env::temp_dir()
        };
        let name = format!(
            "ag{:x}-{:x}-{:x}",
            std::process::id(),
            nanos & 0x00ff_ffff,
            id
        );
        let path = root.join(name);
        fs::create_dir(&path).expect("create short temp dir");
        Self { path }
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub fn write_file(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    fs::write(path, contents).expect("write test file");
}

struct FixedClock {
    millis: u64,
}

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.millis)
    }
}

pub fn test_ports() -> ServerPorts {
    let seed = NEXT_SERVER_SEED.fetch_add(1, Ordering::SeqCst);
    let base = 1_700_000_000_000_u64;
    let timestamp = base + seed * 1_000_000;
    ServerPorts::new(
        Arc::new(FixedClock { millis: timestamp }),
        Box::new(DeterministicIdGenerator::new(timestamp)),
    )
}

pub fn config_for(home: &Path, script: &str) -> (TempDir, ServerConfig) {
    let script_dir = TempDir::new("script");
    let script_path = script_dir.join("mock.json");
    write_file(&script_path, script);
    let cli = CliArgs {
        home: Some(home.to_path_buf()),
        socket: None,
        config: None,
        mock_script: Some(script_path),
    };
    let config = ServerConfig::resolve(&cli, &EnvVars::new(), Path::new("/"))
        .expect("resolve server config");
    (script_dir, config)
}

pub fn start_config(config: ServerConfig) -> Server {
    Server::start_with_ports(config, test_ports()).expect("start agos-server")
}

pub fn start_server(home: &Path, script: &str) -> (TempDir, Server) {
    let (script_guard, config) = config_for(home, script);
    let server = start_config(config);
    (script_guard, server)
}

pub fn response_script(name: &str, chunks: &[&str]) -> String {
    let chunk_list = chunks
        .iter()
        .map(|chunk| serde_json::Value::String((*chunk).to_owned()))
        .collect::<Vec<_>>();
    serde_json::json!({
        "name": name,
        "steps": [{
            "text_chunks": chunk_list,
            "finish_reason": "stop"
        }]
    })
    .to_string()
}

pub fn error_script(agos_code: &str, message: &str, retryable: bool) -> String {
    serde_json::json!({
        "name": "error-script",
        "steps": [{
            "error": {
                "agos_code": agos_code,
                "message": message,
                "retryable": retryable
            }
        }]
    })
    .to_string()
}
