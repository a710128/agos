#![allow(dead_code)]

pub mod events;

use agos_domain::{DeterministicIdGenerator, Timestamp};
use agos_kernel::Clock;
use agos_server::{CliArgs, EnvVars, Server, ServerConfig, ServerPorts};
use agos_testkit::{TempDir, write_file};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_SERVER_SEED: AtomicU64 = AtomicU64::new(0);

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
    let script_dir = TempDir::with_prefix("script");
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
