#![allow(dead_code)]

use agos_server::{CliArgs, EnvVars, Server, ServerConfig};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

pub struct TempDir {
    pub path: PathBuf,
}

impl TempDir {
    pub fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("agos-server-{label}-{}-{id}", std::process::id()));
        fs::create_dir_all(&path).expect("create temp dir");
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

pub fn start_server(home: &Path, script: &str) -> (TempDir, Server) {
    let (script_guard, config) = config_for(home, script);
    let server = Server::start(config).expect("start agos-server");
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
